package runtime

import (
	"testing"
	"time"
)

func TestMockEmailApprovalReplay(t *testing.T) {
	now := time.Date(2026, 1, 1, 12, 0, 0, 0, time.UTC)
	state := State{Mode: "MANAGED", Workflow: ApprovalWorkflow, Status: "READY", NextStep: 1, PolicyHash: "policy"}
	events, request, err := MockEmailProposal(state, "approval-1", now.Add(time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	applyTransitions(t, &state, events)
	if state.Status != "PAUSED_APPROVAL" || state.PendingApproval == nil {
		t.Fatalf("not paused: %+v", state)
	}
	resolution := ApprovalResolution{ID: request.ID, DecisionHash: request.DecisionHash, Outcome: "APPROVED", Actor: "reviewer", ResolvedAt: now}
	granted := MockEmailResolution(resolution)
	for _, event := range granted[1:3] {
		if err := state.Apply(toolEvent(t, 1, event.Kind, event.Payload)); err == nil {
			t.Fatal("effect progressed before approval")
		}
	}
	wrong := resolution
	wrong.DecisionHash = "other"
	if err := state.Apply(toolEvent(t, 1, ApprovalResolved, wrong)); err == nil {
		t.Fatal("accepted different decision hash")
	}
	expired := resolution
	expired.ResolvedAt = request.ExpiresAt
	if err := state.Apply(toolEvent(t, 1, ApprovalResolved, expired)); err == nil {
		t.Fatal("accepted expired approval")
	}
	expired.Outcome = "EXPIRED"
	declined := state
	applyTransitions(t, &declined, MockEmailResolution(expired))
	if declined.Status != "FAILED" || declined.PendingApproval != nil || declined.Result != "" {
		t.Fatalf("invalid expired state: %+v", declined)
	}
	applyTransitions(t, &state, granted)
	if state.Status != "COMPLETED" || state.PendingApproval != nil || state.ApprovalGranted || state.Result != "MOCK_EMAIL_RECORDED" {
		t.Fatalf("invalid completed state: %+v", state)
	}
	if err := state.Apply(toolEvent(t, 1, ApprovalResolved, resolution)); err == nil {
		t.Fatal("consumed approval twice")
	}
}
