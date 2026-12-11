package runtime

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestLocalInvoiceTransitions(t *testing.T) {
	s := State{Mode: "MANAGED", Workflow: LocalInvoiceWorkflow, NextStep: 1, Status: "READY"}
	read, err := LocalInvoiceRead(s)
	if err != nil {
		t.Fatal(err)
	}
	applyTransitions(t, &s, read)
	input, err := LocalInvoiceInput(s)
	if err != nil || !strings.Contains(input, "INV-42 total: INR 1200") {
		t.Fatalf("unexpected invoice facts: %q, %v", input, err)
	}
	incorrect := s
	applyTransitions(t, &incorrect, LocalInvoiceFinished(s, LocalCompletion{Model: "fixture", Summary: "INR 1201"}))
	if incorrect.Status != "FAILED" {
		t.Fatal("accepted a changed invoice total")
	}
	applyTransitions(t, &s, LocalInvoiceFinished(s, LocalCompletion{Model: "fixture", Summary: " INR\n1200 "}))
	if s.Status != "COMPLETED" || s.Result != "INR 1200" || s.SpentMicros != 0 {
		t.Fatalf("unexpected local invoice result: %+v", s)
	}
}

func applyTransitions(t *testing.T, s *State, transitions []Transition) {
	t.Helper()
	step := s.NextStep
	for _, transition := range transitions {
		payload, err := json.Marshal(transition.Payload)
		if err != nil {
			t.Fatal(err)
		}
		if err := s.Apply(Event{Kind: transition.Kind, Step: step, Payload: payload}); err != nil {
			t.Fatalf("apply %s: %v", transition.Kind, err)
		}
	}
}
