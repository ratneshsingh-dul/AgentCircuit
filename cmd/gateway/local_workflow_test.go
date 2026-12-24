package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/api"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

func TestLocalInvoiceWorkflow(t *testing.T) {
	requireTestDatabase(t)
	var calls atomic.Int32
	fake := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("Authorization") != "" {
			t.Error("local model request used an unexpected path or credentials")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(body), "Invoice INV-42 total: INR 1200.") {
			t.Error("policy-checked invoice facts were not forwarded")
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"INR 1200"},"finish_reason":"stop"}],"usage":{"prompt_tokens":23,"completion_tokens":5,"total_tokens":28}}`)
	}))
	defer fake.Close()
	t.Setenv("LOCAL_PROVIDER_URL", fake.URL+"/v1/chat/completions")
	t.Setenv("LOCAL_PROVIDER_MODEL", "fixture")
	verifyLocalWorkflow(t)
	if calls.Load() != 1 {
		t.Fatalf("expected one live completion and zero replay calls, got %d", calls.Load())
	}
}

// This opt-in smoke test uses an already-running, cloud-disabled local model.
func TestInstalledLocalInvoiceWorkflow(t *testing.T) {
	if os.Getenv("LOCAL_PROVIDER_URL") == "" || os.Getenv("LOCAL_PROVIDER_MODEL") == "" {
		t.Skip("set LOCAL_PROVIDER_URL and LOCAL_PROVIDER_MODEL for an installed-model smoke test")
	}
	requireTestDatabase(t)
	verifyLocalWorkflow(t)
}

func requireTestDatabase(t *testing.T) {
	t.Helper()
	if os.Getenv("TEST_ADMIN_DATABASE_URL") == "" || os.Getenv("TEST_DATABASE_URL") == "" {
		t.Skip("set both PostgreSQL test DSNs")
	}
}

func verifyLocalWorkflow(t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 140*time.Second)
	defer cancel()
	admin, err := store.Open(ctx, os.Getenv("TEST_ADMIN_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.Migrate(ctx, "agentcircuit_app"); err != nil {
		t.Fatal(err)
	}
	const tenant = "0b690fd6-ef19-483b-859a-e0b3aae1f0ba"
	if err := admin.SeedTenant(ctx, tenant); err != nil {
		t.Fatal(err)
	}
	st, err := store.Open(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()

	local, err := loadLocalProvider()
	if err != nil || local == nil {
		t.Fatalf("could not configure local provider: %v", err)
	}
	defer local.client.Close()
	const token = "local-workflow-integration-test-token"
	principals := []api.Principal{{TenantID: tenant, TokenDigest: sha256.Sum256([]byte(token))}}
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	createRequest := `{"mode":"MANAGED","workflow":"invoice-local-v1","budget_micros":0}`
	key := "local-invoice-test-" + time.Now().Format("150405.000000000")
	apiRequest := func(handler http.Handler, method, path, input string, status int, output any) {
		t.Helper()
		request := httptest.NewRequest(method, path, bytes.NewBufferString(input))
		request.Header.Set("Authorization", "Bearer "+token)
		request.Header.Set("Idempotency-Key", key)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Code != status {
			t.Fatalf("%s %s: got HTTP %d, want %d: %s", method, path, response.Code, status, response.Body)
		}
		if output != nil {
			if err := json.Unmarshal(response.Body.Bytes(), output); err != nil {
				t.Fatal(err)
			}
		}
	}

	disabled := api.New(st, principals, "test-policy", nil, logger)
	apiRequest(disabled, http.MethodPost, "/v1/sessions", createRequest, 503, nil)
	handler := api.New(st, principals, "test-policy", &api.LocalModel{ID: local.model, Complete: local.client.Complete}, logger)
	var session store.Session
	apiRequest(handler, http.MethodPost, "/v1/sessions", createRequest, 201, &session)
	path := "/v1/sessions/" + session.ID
	apiRequest(disabled, http.MethodPost, path+"/run", "", 503, nil)
	apiRequest(handler, http.MethodPost, path+"/run", "", 202, nil)
	for range 2 {
		if err := st.TickLocalInvoice(ctx, tenant, local.summarize); err != nil {
			t.Fatal(err)
		}
	}

	var trace store.Trace
	apiRequest(handler, http.MethodGet, path+"/trace", "", 200, &trace)
	var modelCall bool
	var terminalDetail json.RawMessage
	var budgetEvents []string
	for _, event := range trace.Events {
		if event.Kind == runtime.ModelCompleted && event.Step == 2 {
			modelCall = bytes.Contains(event.Payload, []byte(local.model))
		}
		if event.Kind == runtime.RunFailed {
			terminalDetail = event.Payload
		}
		if event.Kind == runtime.BudgetReserved || event.Kind == runtime.BudgetSettled {
			var budget runtime.ModelBudget
			if err := json.Unmarshal(event.Payload, &budget); err != nil || event.Step != 2 ||
				budget.Micros != 0 || budget.Step != event.Step || budget.Attempt != 1 {
				t.Fatalf("unexpected budget audit event: %+v, %v", event, err)
			}
			budgetEvents = append(budgetEvents, event.Kind)
		}
	}
	if !modelCall {
		t.Fatalf("trace lacks local model provenance, terminal status %s: %s", trace.Session.Status, terminalDetail)
	}
	if len(budgetEvents) != 2 || budgetEvents[0] != runtime.BudgetReserved || budgetEvents[1] != runtime.BudgetSettled ||
		trace.Budget != (store.BudgetSummary{}) {
		t.Fatalf("unexpected zero-cost trace: %+v, events=%v", trace.Budget, budgetEvents)
	}
	var first, second store.RecordedReplay
	apiRequest(handler, http.MethodPost, path+"/replay", `{"mode":"recorded"}`, 200, &first)
	apiRequest(handler, http.MethodPost, path+"/replay", `{"mode":"recorded"}`, 200, &second)
	if first.State.Status != "COMPLETED" || first.State.Result != "INR 1200" || first.State.SpentMicros != 0 {
		t.Fatalf("unexpected replay state: %+v", first.State)
	}
	if first.StateHash == "" || second.StateHash != first.StateHash || second.ThroughSeq != first.ThroughSeq {
		t.Fatal("replay changed the recorded history")
	}
}
