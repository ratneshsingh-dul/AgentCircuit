package runtime

import "testing"

func TestModelBudgetReplay(t *testing.T) {
	state := State{Mode: "MANAGED", Workflow: InvoiceWorkflow, Status: "READY", NextStep: 1, BudgetMicros: 100}
	budget := ModelBudget{Step: 1, Attempt: 1, Micros: 100}
	reserve := toolEvent(t, 1, BudgetReserved, budget)
	if err := state.Apply(reserve); err != nil {
		t.Fatal(err)
	}
	if err := state.Apply(reserve); err == nil {
		t.Fatal("accepted duplicate reservation")
	}
	if err := state.Apply(toolEvent(t, 1, BudgetSettled, budget)); err == nil {
		t.Fatal("settled before completion")
	}
	if err := state.Apply(toolEvent(t, 1, ModelCompleted, FixtureAction{Call: &Proposal{ID: "c1"}, UsageMicros: 99})); err == nil {
		t.Fatal("accepted a model charge different from the reservation")
	}
	if err := state.Apply(toolEvent(t, 1, ModelCompleted, FixtureAction{Call: &Proposal{ID: "c1"}, UsageMicros: 100})); err != nil {
		t.Fatal(err)
	}
	wrong := budget
	wrong.Attempt++
	if err := state.Apply(toolEvent(t, 1, BudgetSettled, wrong)); err == nil {
		t.Fatal("settled the wrong attempt")
	}
	if err := state.Apply(toolEvent(t, 1, BudgetSettled, budget)); err != nil {
		t.Fatal(err)
	}
	if state.SpentMicros != 100 || state.ModelBudget != nil {
		t.Fatalf("unexpected settlement: %+v", state)
	}
}

func TestLocalBudgetReleaseDoesNotCharge(t *testing.T) {
	state := State{Mode: "MANAGED", Workflow: LocalInvoiceWorkflow, Status: "RUNNING", NextStep: 2}
	budget := ModelBudget{Step: 2, Attempt: 1}
	applyTransitions(t, &state, []Transition{{BudgetReserved, budget}, {BudgetReleased, budget}})
	if state.SpentMicros != 0 || state.ModelBudget != nil || state.NextStep != 2 {
		t.Fatalf("unexpected release: %+v", state)
	}
}
