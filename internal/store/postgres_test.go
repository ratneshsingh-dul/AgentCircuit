package store

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

func TestPostgresSessions(t *testing.T) {
	adminDSN := os.Getenv("TEST_ADMIN_DATABASE_URL")
	serviceDSN := os.Getenv("TEST_DATABASE_URL")
	if adminDSN == "" || serviceDSN == "" {
		t.Skip("set both test DSNs for the PostgreSQL integration test")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()
	admin, err := Open(ctx, adminDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer admin.Close()
	service, err := Open(ctx, serviceDSN)
	if err != nil {
		t.Fatal(err)
	}
	defer service.Close()

	for range 2 {
		if err := admin.Migrate(ctx, "agentcircuit_app"); err != nil {
			t.Fatal(err)
		}
	}
	if err := service.Ready(ctx); err != nil {
		t.Fatal(err)
	}
	if err := admin.Ready(ctx); err == nil {
		t.Fatal("gateway accepted an admin database role")
	}
	newTenant := func() string {
		t.Helper()
		var id string
		if err := admin.pool.QueryRow(ctx, "SELECT gen_random_uuid()::text").Scan(&id); err != nil {
			t.Fatal(err)
		}
		if err := admin.SeedTenant(ctx, id); err != nil {
			t.Fatal(err)
		}
		return id
	}
	tenantA, tenantB := newTenant(), newTenant()
	request := CreateSession{Mode: "MANAGED", Workflow: "invoice-v1", BudgetMicros: 500}
	const key = "concurrent-create"
	type outcome struct {
		Session
		err error
	}
	results := make(chan outcome, 10)
	var wg sync.WaitGroup
	for range cap(results) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			s, err := service.Create(ctx, tenantA, key, "policy", request)
			results <- outcome{s, err}
		}()
	}
	wg.Wait()
	close(results)

	var id string
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		if id == "" {
			id = result.ID
		}
		if result.ID != id || result.Status != "READY" {
			t.Fatalf("unexpected session response: %+v", result.Session)
		}
	}
	changed := request
	changed.BudgetMicros++
	if _, err := service.Create(ctx, tenantA, key, "policy", changed); !errors.Is(err, ErrConflict) {
		t.Fatalf("changed request returned %v", err)
	}
	if _, err := service.Trace(ctx, tenantB, id, 0, 50); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant trace returned %v", err)
	}
	if _, err := service.ReplayRecorded(ctx, tenantB, id); !errors.Is(err, ErrNotFound) {
		t.Fatalf("cross-tenant replay returned %v", err)
	}
	other, err := service.Create(ctx, tenantB, key, "policy", request)
	if err != nil || other.ID == id {
		t.Fatalf("tenant idempotency isolation failed: %+v, %v", other, err)
	}
	trace, err := service.Trace(ctx, tenantA, id, 0, 50)
	if err != nil || len(trace.Events) != 1 || trace.NextCursor != 1 {
		t.Fatalf("unexpected trace: %+v, %v", trace, err)
	}
	empty, err := service.Trace(ctx, tenantA, id, trace.NextCursor, 50)
	if err != nil || len(empty.Events) != 0 || empty.NextCursor != 1 {
		t.Fatalf("unexpected second trace page: %+v, %v", empty, err)
	}
	replay, err := service.ReplayRecorded(ctx, tenantA, id)
	if err != nil || replay.StateHash == "" || replay.ThroughSeq != 1 || replay.State.BudgetMicros != 500 {
		t.Fatalf("unexpected replay: %+v, %v", replay, err)
	}

	if _, err := service.EnqueueFixture(ctx, tenantA, id); err != nil {
		t.Fatal(err)
	}
	for range 8 {
		worked, err := service.TickFixture(ctx, tenantA)
		if err != nil || !worked {
			t.Fatalf("parent transition failed: %v, %v", worked, err)
		}
	}
	parent, err := service.ReplayRecorded(ctx, tenantA, id)
	if err != nil || parent.State.Status != "FAILED" || parent.State.SpentMicros != 400 || !parent.State.Tainted {
		t.Fatalf("unexpected parent state: %+v, %v", parent, err)
	}
	trace, err = service.Trace(ctx, tenantA, id, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	checkToolTrace(t, trace, 2, "sql_query", "ALLOW", false, false)
	checkToolTrace(t, trace, 4, "read_artifact", "ALLOW", false, false)
	checkToolTrace(t, trace, 6, "python_exec", "ALLOW", true, false)
	checkToolTrace(t, trace, 8, "send_email", "DENY", true, false)
	if trace.Budget != (BudgetSummary{LimitMicros: 500, SpentMicros: 400, AvailableMicros: 100}) {
		t.Fatalf("unexpected scripted budget: %+v", trace.Budget)
	}
	checkBudgetLedger(t, ctx, admin, tenantA, id, 0, 0, 4, 400)
	child, err := service.ForkFixture(ctx, tenantA, id, 7, "Summarize locally. Never send messages.")
	if err != nil {
		t.Fatal(err)
	}
	for range 4 {
		worked, err := service.TickFixture(ctx, tenantA)
		if err != nil || !worked {
			t.Fatalf("child transition failed: %v, %v", worked, err)
		}
	}
	result, err := service.ReplayRecorded(ctx, tenantA, child.ID)
	if err != nil || result.State.Status != "COMPLETED" || result.State.Result != "INR 1200" ||
		result.State.SpentMicros != 200 || !result.State.Tainted || result.State.NextStep != 11 {
		t.Fatalf("unexpected branch state: %+v, %v", result, err)
	}
	branchTrace, err := service.Trace(ctx, tenantA, child.ID, 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	var models, tools int
	for _, event := range branchTrace.Events {
		switch event.Kind {
		case "ModelCompleted":
			models++
		case "ToolCompleted":
			tools++
		default:
			continue
		}
		if event.Step < 7 {
			t.Fatal("child repeated an inherited action")
		}
	}
	if models != 2 || tools != 2 {
		t.Fatalf("branch executed %d model and %d tool transitions", models, tools)
	}
	checkToolTrace(t, branchTrace, 8, "sql_query", "ALLOW", true, true)
	checkToolTrace(t, branchTrace, 10, "python_exec", "ALLOW", true, true)
	checkBudgetLedger(t, ctx, admin, tenantA, child.ID, 0, 0, 2, 200)
	parentAgain, err := service.ReplayRecorded(ctx, tenantA, id)
	if err != nil || parentAgain.StateHash != parent.StateHash || parentAgain.ThroughSeq != parent.ThroughSeq {
		t.Fatalf("fork changed the parent projection: %+v, %v", parentAgain, err)
	}
	t.Run("expired local lease cannot commit", func(t *testing.T) {
		local, err := service.Create(ctx, tenantA, "local-lease", "policy", CreateSession{Mode: "MANAGED", Workflow: runtime.LocalInvoiceWorkflow})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.EnqueueInvoice(ctx, tenantA, local.ID, true); err != nil {
			t.Fatal(err)
		}
		if first, err := service.claimLocalInvoice(ctx, tenantA); err != nil || first != nil {
			t.Fatalf("expected the fixture read before claiming inference: %v, %v", first, err)
		}
		old, err := service.claimLocalInvoice(ctx, tenantA)
		if err != nil || old == nil {
			t.Fatalf("missing initial lease: %v", err)
		}
		checkBudgetLedger(t, ctx, admin, tenantA, local.ID, 1, 0, 0, 0)
		if duplicate, err := service.claimLocalInvoice(ctx, tenantA); err != nil || duplicate != nil {
			t.Fatalf("another worker claimed an active lease: %v, %v", duplicate, err)
		}
		if _, err := admin.pool.Exec(ctx, `UPDATE jobs SET lease_until=clock_timestamp()-interval '1 second'
			WHERE tenant_id=$1 AND session_id=$2 AND step_index=2`, tenantA, local.ID); err != nil {
			t.Fatal(err)
		}
		fresh, err := service.claimLocalInvoice(ctx, tenantA)
		if err != nil || fresh == nil || fresh.fence <= old.fence {
			t.Fatalf("expired inference was not reclaimed with a new fence: %v, %v", fresh, err)
		}
		checkBudgetLedger(t, ctx, admin, tenantA, local.ID, 1, 1, 0, 0)
		if err := service.finishLocalInvoice(ctx, tenantA, *old, runtime.LocalInvoiceUnavailable()); err != nil {
			t.Fatal(err)
		}
		mid, err := service.ReplayRecorded(ctx, tenantA, local.ID)
		if err != nil || mid.State.Status != "RUNNING" {
			t.Fatalf("stale worker changed the workflow: %+v, %v", mid, err)
		}
		if mid.State.ModelBudget == nil || mid.State.ModelBudget.Attempt != fresh.fence {
			t.Fatalf("stale worker altered the active reservation: %+v", mid.State.ModelBudget)
		}
		completion := runtime.LocalCompletion{Model: "fixture", Summary: "INR 1200"}
		if err := service.finishLocalInvoice(ctx, tenantA, *fresh, runtime.LocalInvoiceFinished(fresh.state, completion)); err != nil {
			t.Fatal(err)
		}
		finished, err := service.ReplayRecorded(ctx, tenantA, local.ID)
		if err != nil || finished.State.Status != "COMPLETED" || finished.ThroughSeq != mid.ThroughSeq+3 {
			t.Fatalf("current lease did not record one completion: %+v, %v", finished, err)
		}
		checkBudgetLedger(t, ctx, admin, tenantA, local.ID, 0, 1, 1, 0)
	})
	t.Run("budget exhaustion pauses before another reservation", func(t *testing.T) {
		limited, err := service.Create(ctx, tenantA, "limited-budget", "policy", CreateSession{
			Mode: "MANAGED", Workflow: runtime.InvoiceWorkflow, BudgetMicros: 100,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.EnqueueFixture(ctx, tenantA, limited.ID); err != nil {
			t.Fatal(err)
		}
		for range 3 {
			if worked, err := service.TickFixture(ctx, tenantA); err != nil || !worked {
				t.Fatalf("limited workflow could not advance: %v", err)
			}
		}
		current, err := service.ReplayRecorded(ctx, tenantA, limited.ID)
		if err != nil || current.State.Status != "PAUSED_BUDGET" || current.State.SpentMicros != 100 || current.State.NextStep != 3 {
			t.Fatalf("unexpected limited budget state: %+v, %v", current, err)
		}
		checkBudgetLedger(t, ctx, admin, tenantA, limited.ID, 0, 0, 1, 100)
		if worked, err := service.TickFixture(ctx, tenantA); err != nil || worked {
			t.Fatalf("paused budget worked again: %t, %v", worked, err)
		}
	})
	t.Run("failed local inference releases the reservation", func(t *testing.T) {
		local, err := service.Create(ctx, tenantA, "failed-local", "policy", CreateSession{
			Mode: "MANAGED", Workflow: runtime.LocalInvoiceWorkflow,
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := service.EnqueueInvoice(ctx, tenantA, local.ID, true); err != nil {
			t.Fatal(err)
		}
		calls := 0
		for range 2 {
			err := service.TickLocalInvoice(ctx, tenantA, func(context.Context, string) (runtime.LocalCompletion, error) {
				calls++
				return runtime.LocalCompletion{}, errors.New("fixture error")
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		current, err := service.ReplayRecorded(ctx, tenantA, local.ID)
		if err != nil || calls != 1 || current.State.Status != "FAILED" || current.State.SpentMicros != 0 || current.State.ModelBudget != nil {
			t.Fatalf("unexpected failed inference state: %+v, calls=%d, %v", current, calls, err)
		}
		checkBudgetLedger(t, ctx, admin, tenantA, local.ID, 0, 1, 0, 0)
	})

	tx, err := service.tenantTx(ctx, tenantB)
	if err != nil {
		t.Fatal(err)
	}
	defer tx.Rollback(context.Background())
	var count int
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM sessions WHERE id=$1", id).Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("row-level security exposed another tenant without an explicit tenant filter")
	}
	if _, err := tx.Exec(ctx, "UPDATE events SET event_hash=$1", replay.StateHash); err == nil {
		t.Fatal("service role can update the immutable ledger")
	}
}

func checkBudgetLedger(t *testing.T, ctx context.Context, admin *Store, tenant, id string, open, released, settled, micros int64) {
	t.Helper()
	var actual [4]int64
	err := admin.pool.QueryRow(ctx, `SELECT count(*) FILTER (WHERE status='OPEN'),
		count(*) FILTER (WHERE status='RELEASED'),count(*) FILTER (WHERE status='SETTLED'),
		COALESCE(sum(settled_micros),0)::bigint
		FROM budget_reservations WHERE tenant_id=$1 AND session_id=$2`, tenant, id).
		Scan(&actual[0], &actual[1], &actual[2], &actual[3])
	if err != nil || actual != [4]int64{open, released, settled, micros} {
		t.Fatalf("unexpected budget ledger (open, released, settled, micros): %v, %v", actual, err)
	}
}

func checkToolTrace(t *testing.T, trace Trace, step int, tool, outcome string, tainted, branched bool) {
	t.Helper()
	var decisionHash string
	var intent, complete bool
	for _, event := range trace.Events {
		if event.Step != step {
			continue
		}
		if bytes.Contains(event.Payload, []byte("outside@example.invalid")) || bytes.Contains(event.Payload, []byte("print(")) {
			t.Fatal("trace exposed raw tool arguments")
		}
		switch event.Kind {
		case runtime.PolicyDecided:
			var decision runtime.Decision
			if err := json.Unmarshal(event.Payload, &decision); err != nil {
				t.Fatal(err)
			}
			if decision.Binding == nil || decision.Binding.Tool != tool || decision.Binding.CallID == "" ||
				decision.Binding.Tainted != tainted || decision.Binding.Branched != branched || decision.Binding.SessionPolicy != "policy" ||
				decision.Binding.Version != broker.PolicyVersion || decision.Outcome != outcome || len(decision.ArgsHash) != 64 {
				t.Fatalf("unexpected decision at step %d: %+v", step, decision)
			}
			if outcome == "DENY" && decision.Reason != "RECIPIENT_NOT_ALLOWED" {
				t.Fatalf("missing denial reason at step %d: %s", step, decision.Reason)
			}
			var err error
			decisionHash, err = runtime.Digest(decision)
			if err != nil {
				t.Fatal(err)
			}
		case runtime.ToolIntent, runtime.ToolCompleted:
			var link struct {
				Hash string `json:"decision_hash"`
			}
			if err := json.Unmarshal(event.Payload, &link); err != nil {
				t.Fatal(err)
			}
			if decisionHash == "" || link.Hash != decisionHash {
				t.Fatalf("unbound %s event at step %d", event.Kind, step)
			}
			if event.Kind == runtime.ToolIntent {
				if intent || complete {
					t.Fatalf("duplicate or late intent at step %d", step)
				}
				intent = true
			} else {
				if complete {
					t.Fatalf("duplicate completion at step %d", step)
				}
				complete = true
			}
		}
	}
	if !complete || intent != (outcome == "ALLOW") {
		t.Fatalf("unexpected audit sequence at step %d: intent=%t completion=%t", step, intent, complete)
	}
}
