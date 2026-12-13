package runtime

import (
	"encoding/json"
	"testing"
)

func toolEvent(t *testing.T, step int, kind string, payload any) Event {
	t.Helper()
	body, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	return Event{Step: step, Kind: kind, Payload: body}
}

func TestToolDecisionBindsReplayContext(t *testing.T) {
	s := State{Mode: "MANAGED", Workflow: InvoiceWorkflow, Status: "RUNNING", PolicyHash: "session-policy",
		NextStep: 8, Tainted: true, Pending: &Proposal{ID: "c4", Tool: "send_email", Argument: "outside@example.invalid"}}
	events, err := invoiceToolTransitions(s)
	if err != nil {
		t.Fatal(err)
	}
	decision := events[0].Payload.(Decision)
	for name, mutate := range map[string]func(*Decision){
		"policy":   func(d *Decision) { d.Binding.SessionPolicy = "different" },
		"version":  func(d *Decision) { d.Binding.Version = "different" },
		"taint":    func(d *Decision) { d.Binding.Tainted = false },
		"branch":   func(d *Decision) { d.Binding.Branched = true },
		"argument": func(d *Decision) { d.ArgsHash = "different" },
		"outcome":  func(d *Decision) { d.Outcome = "ALLOW" },
	} {
		t.Run(name, func(t *testing.T) {
			copyDecision, binding := decision, *decision.Binding
			copyDecision.Binding = &binding
			mutate(&copyDecision)
			candidate := s
			if err := candidate.Apply(toolEvent(t, 8, PolicyDecided, copyDecision)); err == nil {
				t.Fatal("replay accepted a changed decision")
			}
		})
	}
	candidate := s
	if err := candidate.Apply(toolEvent(t, 8, PolicyDecided, decision)); err != nil {
		t.Fatal(err)
	}
	hash, err := Digest(decision)
	if err != nil {
		t.Fatal(err)
	}
	if err := candidate.Apply(toolEvent(t, 8, ToolIntent, toolIntent{DecisionHash: hash})); err == nil {
		t.Fatal("denied tool recorded a dispatch intent")
	}
	if err := candidate.Apply(toolEvent(t, 8, ToolCompleted, FixtureAction{Result: "unexpected output", DecisionHash: hash})); err == nil {
		t.Fatal("denied tool returned output")
	}
	applyTransitions(t, &s, events)
	if s.Status != "FAILED" || !s.Tainted || s.PendingPolicy != nil {
		t.Fatalf("unexpected replay result %+v", s)
	}
}

func TestAllowedToolRequiresMatchingIntentAndTaint(t *testing.T) {
	s := State{Mode: "MANAGED", Workflow: InvoiceWorkflow, Status: "RUNNING", NextStep: 4,
		Pending: &Proposal{ID: "c2", Tool: "read_artifact", Argument: invoiceArtifact}}
	transitions, err := invoiceToolTransitions(s)
	if err != nil {
		t.Fatal(err)
	}
	applyTransitions(t, &s, transitions[:1])
	completion := toolEvent(t, 4, ToolCompleted, transitions[len(transitions)-1].Payload)
	if err := s.Apply(completion); err == nil {
		t.Fatal("accepted completion with missing intent")
	}
	if err := s.Apply(toolEvent(t, 4, ToolIntent, toolIntent{DecisionHash: "wrong"})); err == nil {
		t.Fatal("accepted intent bound to a different decision")
	}
	applyTransitions(t, &s, transitions[1:2])
	if err := s.Apply(completion); err == nil {
		t.Fatal("accepted untrusted output without taint")
	}
	applyTransitions(t, &s, transitions[2:])
	if !s.Tainted || s.PendingToolIntent || s.NextStep != 5 {
		t.Fatalf("unexpected state after replay %+v", s)
	}
}

func TestLegacyDecisionHistoryCanStillReduce(t *testing.T) {
	s := State{Mode: "MANAGED", Workflow: InvoiceWorkflow, Status: "RUNNING", NextStep: 2, Pending: &Proposal{ID: "c1", Tool: "sql_query", Argument: invoiceRead}}
	applyTransitions(t, &s, []Transition{
		{PolicyDecided, Decision{Outcome: "ALLOW", Reason: "FIXTURE_ALLOWLIST", ArgsHash: "legacy"}},
		{ToolCompleted, FixtureAction{Result: localSummary}},
	})
	if s.NextStep != 3 || s.Result != localSummary || s.PendingPolicy != nil {
		t.Fatalf("unexpected legacy replay %+v", s)
	}
}
