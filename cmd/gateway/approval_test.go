package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/api"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

func TestMockEmailApprovalEndToEnd(t *testing.T) {
	requireTestDatabase(t)
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	const tenant = "c710dbb1-407f-4972-9385-46d21ec13adc"
	const other = "3e2096a7-8c1a-4dac-9e37-e5f300151451"
	const member = "integration-session-token-local-only"
	const reviewer = "integration-reviewer-token-local-only"
	const otherReviewer = "integration-reviewer-cross-tenant-token"
	admin, err := store.Open(ctx, os.Getenv("TEST_ADMIN_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	if err := admin.Migrate(ctx, "agentcircuit_app"); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{tenant, other} {
		if err := admin.SeedTenant(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	st, err := store.Open(ctx, os.Getenv("TEST_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	handler := api.New(st, []api.Principal{{TenantID: tenant, TokenDigest: sha256.Sum256([]byte(member))}}, "fixture-policy", nil,
		slog.New(slog.NewTextHandler(io.Discard, nil)),
		api.Principal{TenantID: tenant, TokenDigest: sha256.Sum256([]byte(reviewer))},
		api.Principal{TenantID: other, TokenDigest: sha256.Sum256([]byte(otherReviewer))})
	server := httptest.NewServer(handler)
	defer server.Close()
	request := func(token, path, key, body string, status int) guardHTTPResult {
		t.Helper()
		res, err := guardRequest(server.URL+path, token, "", key, body)
		if err != nil || res.status != status {
			t.Fatalf("%s wanted %d: %+v, %v", path, status, res, err)
		}
		return res
	}
	db, err := pgx.Connect(ctx, os.Getenv("TEST_ADMIN_DATABASE_URL"))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close(ctx)
	checkEffects := func(id string, want int) {
		t.Helper()
		var count int
		err := db.QueryRow(ctx, `SELECT count(*) FROM effects WHERE tenant_id=$1 AND session_id=$2 AND status='SUCCEEDED'`, tenant, id).Scan(&count)
		if err != nil || count != want {
			t.Fatalf("effect count %d, want %d: %v", count, want, err)
		}
	}
	newApproval := func() (string, string, runtime.ApprovalRequest) {
		t.Helper()
		response := request(member, "/v1/sessions", fmt.Sprint(time.Now().UnixNano()), `{"mode":"MANAGED","workflow":"invoice-approval-v1","budget_micros":0}`, 201)
		var session store.Session
		if err := json.Unmarshal([]byte(response.body), &session); err != nil {
			t.Fatal(err)
		}
		path := "/v1/sessions/" + session.ID
		request(member, path+"/run", "run", "{}", 202)
		if err := st.TickApproval(ctx, tenant); err != nil {
			t.Fatal(err)
		}
		response = request(member, path+"/trace", "", "", 200)
		var trace store.Trace
		if err := json.Unmarshal([]byte(response.body), &trace); err != nil {
			t.Fatal(err)
		}
		if trace.Session.Status != "PAUSED_APPROVAL" {
			t.Fatalf("mock email did not pause: %+v", trace.Session)
		}
		checkEffects(session.ID, 0)
		for _, event := range trace.Events {
			if event.Kind != runtime.ApprovalRequested {
				continue
			}
			var approval runtime.ApprovalRequest
			if err := json.Unmarshal(event.Payload, &approval); err != nil {
				t.Fatal(err)
			}
			return session.ID, path, approval
		}
		t.Fatal("trace did not include the approval")
		return "", "", runtime.ApprovalRequest{}
	}
	body := func(req runtime.ApprovalRequest, outcome string) string {
		t.Helper()
		content, err := json.Marshal(store.ApprovalInput{Outcome: outcome, ArgsHash: req.ArgsHash, PolicyHash: req.PolicyHash})
		if err != nil {
			t.Fatal(err)
		}
		return string(content)
	}

	id, path, approval := newApproval()
	resolve := path + "/approvals/" + approval.ID + "/resolve"
	payload := body(approval, "APPROVE")
	request(member, resolve, "", payload, 401)
	request(otherReviewer, resolve, "", payload, 404)
	request(reviewer, resolve, "", strings.Replace(payload, approval.ArgsHash, strings.Repeat("0", 64), 1), 409)
	checkEffects(id, 0)
	const retries = 5
	results := make(chan string, retries)
	var wg sync.WaitGroup
	for range retries {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := guardRequest(server.URL+resolve, reviewer, "", "", payload)
			if err != nil || res.status != 200 {
				t.Errorf("approver request %+v, %v", res, err)
				return
			}
			results <- res.body
		}()
	}
	wg.Wait()
	close(results)
	var first string
	for result := range results {
		if first == "" {
			first = result
		}
		if result != first {
			t.Fatal("approval retry changed the response")
		}
	}
	if !strings.Contains(first, `"status":"CONSUMED"`) {
		t.Fatalf("approval was not consumed: %s", first)
	}
	checkEffects(id, 1)
	request(reviewer, resolve, "", body(approval, "REJECT"), 409)
	replayed, err := st.ReplayRecorded(ctx, tenant, id)
	if err != nil || replayed.State.Status != "COMPLETED" || replayed.State.Result != "MOCK_EMAIL_RECORDED" || replayed.State.PendingApproval != nil {
		t.Fatalf("unexpected mock receipt replay: %+v, %v", replayed, err)
	}
	checkEffects(id, 1)

	rejectedID, rejectedPath, pending := newApproval()
	rejectRoute := rejectedPath + "/approvals/" + pending.ID + "/resolve"
	res := request(reviewer, rejectRoute, "", body(pending, "REJECT"), 200)
	if !strings.Contains(res.body, `"status":"REJECTED"`) {
		t.Fatalf("unexpected rejection result: %s", res.body)
	}
	request(reviewer, rejectRoute, "", body(pending, "APPROVE"), 409)
	replayed, err = st.ReplayRecorded(ctx, tenant, rejectedID)
	if err != nil || replayed.State.Status != "FAILED" || replayed.State.Result != "" {
		t.Fatalf("rejected action was executed: %+v, %v", replayed, err)
	}
	checkEffects(rejectedID, 0)
}
