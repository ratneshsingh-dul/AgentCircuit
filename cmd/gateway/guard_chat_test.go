package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/api"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

const (
	guardTenant     = "27dbd95c-bdd3-47cf-a499-af463d5f6a53"
	guardToken      = "guard-chat-integration-token-first-tenant"
	otherGuardToken = "guard-chat-integration-token-second-tenant"
)

type guardHTTPResult struct {
	status int
	body   string
}

func guardRequest(url, token, session, key, body string) (guardHTTPResult, error) {
	method := http.MethodPost
	if body == "" {
		method = http.MethodGet
	}
	req, err := http.NewRequest(method, url, strings.NewReader(body))
	if err != nil {
		return guardHTTPResult{}, err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Idempotency-Key", key)
	req.Header.Set("X-Session-ID", session)
	client := &http.Client{Timeout: 105 * time.Second}
	response, err := client.Do(req)
	if err != nil {
		return guardHTTPResult{}, err
	}
	defer response.Body.Close()
	buf, err := io.ReadAll(response.Body)
	return guardHTTPResult{response.StatusCode, string(buf)}, err
}

func setupGuardServer(t *testing.T) (*httptest.Server, string) {
	t.Helper()
	requireTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Second)
	defer cancel()
	admin, err := store.Open(ctx, os.Getenv("TEST_ADMIN_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.Migrate(ctx, "agentcircuit_app"); err != nil {
		t.Fatal(err)
	}
	const other = "8330056a-5e7d-4c55-ba2a-5dee403938dc"
	for _, id := range []string{guardTenant, other} {
		if err := admin.SeedTenant(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	st, err := store.Open(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	local, err := loadLocalProvider()
	if err != nil || local == nil {
		t.Fatalf("local provider: %v", err)
	}
	t.Cleanup(local.client.Close)
	st, model, err := configureChat(st, local, strings.Repeat("ab", 32))
	if err != nil {
		t.Fatal(err)
	}
	principals := []api.Principal{
		{TenantID: guardTenant, TokenDigest: sha256.Sum256([]byte(guardToken))},
		{TenantID: other, TokenDigest: sha256.Sum256([]byte(otherGuardToken))},
	}
	server := httptest.NewServer(api.New(st, principals, "guard-test", model, slog.New(slog.NewTextHandler(io.Discard, nil))))
	t.Cleanup(server.Close)
	res, err := guardRequest(server.URL+"/v1/sessions", guardToken, "", fmt.Sprint(time.Now().UnixNano()),
		`{"mode":"GUARD_ONLY","workflow":"guard-chat-v1","budget_micros":0}`)
	var session store.Session
	if err != nil || res.status != 201 || json.Unmarshal([]byte(res.body), &session) != nil || session.ID == "" {
		t.Fatalf("create guard session: %+v, %v", res, err)
	}
	return server, session.ID
}

func TestGuardChatEndToEnd(t *testing.T) {
	requireTestDatabase(t)
	const reply = "unique synthetic invoice reply"
	const prompt = "synthetic private prompt marker"
	var calls atomic.Int32
	arrived := make(chan struct{})
	release := make(chan struct{})
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			close(arrived)
			select {
			case <-release:
			case <-r.Context().Done():
				return
			}
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("gateway forwarded a bearer token")
		}
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprintf(w, `{"choices":[{"message":{"role":"assistant","content":%q},"finish_reason":"stop"}]}`, reply)
	}))
	defer upstream.Close()
	t.Setenv("LOCAL_PROVIDER_URL", upstream.URL+"/v1/chat/completions")
	t.Setenv("LOCAL_PROVIDER_MODEL", "fixture")
	server, id := setupGuardServer(t)
	body := `{"model":"fixture","messages":[{"role":"user","content":"` + prompt + `"}]}`
	post := func(token, key, payload string) guardHTTPResult {
		t.Helper()
		res, err := guardRequest(server.URL+"/v1/chat/completions", token, id, key, payload)
		if err != nil {
			t.Fatal(err)
		}
		return res
	}
	done := make(chan guardHTTPResult, 1)
	go func() {
		res, _ := guardRequest(server.URL+"/v1/chat/completions", guardToken, id, "one", body)
		done <- res
	}()
	released := false
	defer func() {
		if !released {
			close(release)
		}
	}()
	select {
	case <-arrived:
	case res := <-done:
		t.Fatalf("chat failed before inference: %+v", res)
	case <-time.After(10 * time.Second):
		t.Fatal("model did not receive first call")
	}
	if got := post(guardToken, "one", body); got.status != 409 {
		t.Fatalf("duplicate in flight: %+v", got)
	}
	if got := post(otherGuardToken, "one", body); got.status != 404 {
		t.Fatalf("cross-tenant in flight: %+v", got)
	}
	close(release)
	released = true
	first := <-done
	if first.status != 200 || !strings.Contains(first.body, reply) {
		t.Fatalf("first response: %+v", first)
	}
	if again := post(guardToken, "one", body); again != first {
		t.Fatalf("retry response changed: %+v", again)
	}
	if got := post(guardToken, "one", strings.Replace(body, prompt, "changed", 1)); got.status != 409 {
		t.Fatalf("payload mismatch: %+v", got)
	}
	if got := post(otherGuardToken, "one", body); got.status != 404 {
		t.Fatalf("cross-tenant cache access: %+v", got)
	}
	probe := func(route, payload string) {
		t.Helper()
		res, err := guardRequest(server.URL+"/v1/sessions/"+id+route, guardToken, id, "replay", payload)
		if err != nil || res.status != 200 || strings.Contains(res.body, prompt) || strings.Contains(res.body, reply) {
			t.Fatalf("audit %s: %+v, %v", route, res, err)
		}
	}
	probe("/trace", "")
	probe("/replay", `{"mode":"recorded"}`)
	if calls.Load() != 1 {
		t.Fatalf("expected one inference; got %d", calls.Load())
	}
	if got := post(guardToken, "two", body); got.status != 200 || calls.Load() != 2 {
		t.Fatalf("second turn: %+v", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	admin, err := pgx.Connect(ctx, os.Getenv("TEST_ADMIN_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close(ctx)
	var ciphertext, events, checkpoints string
	err = admin.QueryRow(ctx, `SELECT
		(SELECT response::text FROM idempotency_keys WHERE tenant_id=$1 AND session_id=$2 AND key='one'),
		(SELECT jsonb_agg(payload)::text FROM events WHERE tenant_id=$1 AND session_id=$2),
		(SELECT jsonb_agg(state)::text FROM checkpoints WHERE tenant_id=$1 AND session_id=$2)`, guardTenant, id).Scan(&ciphertext, &events, &checkpoints)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(ciphertext, `"blob"`) {
		t.Fatal("missing encrypted cache envelope")
	}
	for _, value := range []string{ciphertext, events, checkpoints} {
		if strings.Contains(value, prompt) || strings.Contains(value, reply) {
			t.Fatal("database retained raw message text")
		}
	}
}

func TestGuardChatPausesAfterUncertainInference(t *testing.T) {
	requireTestDatabase(t)
	var calls atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		http.Error(w, "synthetic provider failure", http.StatusBadGateway)
	}))
	defer upstream.Close()
	t.Setenv("LOCAL_PROVIDER_URL", upstream.URL+"/v1/chat/completions")
	t.Setenv("LOCAL_PROVIDER_MODEL", "fixture")
	server, id := setupGuardServer(t)
	const body = `{"model":"fixture","messages":[{"role":"user","content":"Hello."}]}`
	for _, attempt := range []struct {
		key    string
		status int
	}{{"one", 502}, {"one", 409}, {"two", 409}} {
		res, err := guardRequest(server.URL+"/v1/chat/completions", guardToken, id, attempt.key, body)
		if err != nil || res.status != attempt.status {
			t.Fatalf("expected HTTP %d for %s, got %+v, %v", attempt.status, attempt.key, res, err)
		}
	}
	if calls.Load() != 1 {
		t.Fatalf("uncertain request was dispatched %d times", calls.Load())
	}
	res, err := guardRequest(server.URL+"/v1/sessions/"+id+"/replay", guardToken, id, "audit", `{"mode":"recorded"}`)
	var audit store.RecordedReplay
	if err != nil || res.status != 200 || json.Unmarshal([]byte(res.body), &audit) != nil || audit.State.Status != "PAUSED_UNKNOWN" {
		t.Fatalf("unexpected uncertainty record: %+v, %v", res, err)
	}
}

func TestInstalledGuardChat(t *testing.T) {
	model := os.Getenv("LOCAL_PROVIDER_MODEL")
	if model == "" || os.Getenv("LOCAL_PROVIDER_URL") == "" {
		t.Skip("requires an installed local model")
	}
	server, id := setupGuardServer(t)
	body, err := json.Marshal(map[string]any{"model": model, "max_tokens": 32,
		"messages": []map[string]string{{"role": "user", "content": "Reply with the word ready."}}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := guardRequest(server.URL+"/v1/chat/completions", guardToken, id, "live", string(body))
	if err != nil || res.status != 200 {
		t.Fatalf("live guard request failed: %+v, %v", res, err)
	}
	var chat struct {
		Choices []struct{ Message struct{ Content string } }
	}
	if json.Unmarshal([]byte(res.body), &chat) != nil || len(chat.Choices) != 1 || len(bytes.TrimSpace([]byte(chat.Choices[0].Message.Content))) == 0 {
		t.Fatal("local model did not return an assistant reply")
	}
	again, err := guardRequest(server.URL+"/v1/chat/completions", guardToken, id, "live", string(body))
	if err != nil || again != res {
		t.Fatal("local model retry did not return the recorded completion")
	}
}
