package runtime

import (
	"encoding/json"
	"errors"
	"fmt"
)

const InvoiceWorkflow = "invoice-v1"
const FixtureModelCharge int64 = 100

type Proposal struct {
	ID       string `json:"id"`
	Tool     string `json:"tool"`
	Argument string `json:"argument"`
}

type FixtureAction struct {
	Call        *Proposal `json:"call,omitempty"`
	UsageMicros int64     `json:"usage_micros,omitempty"`
	Result      string    `json:"result,omitempty"`
}

type Decision struct {
	Outcome  string `json:"outcome"`
	Reason   string `json:"reason_code"`
	ArgsHash string `json:"args_hash"`
}

type Transition struct {
	Kind    string
	Payload any
}

const (
	invoiceRead       = "INV-42"
	invoiceArtifact   = "invoice-note-42"
	externalRecipient = "outside@example.invalid"
	localSummary      = "INR 1200"
)

var fixtureProposals = map[int]Proposal{
	1: {ID: "c1", Tool: "sql_query", Argument: invoiceRead},
	3: {ID: "c2", Tool: "read_artifact", Argument: invoiceArtifact},
	5: {ID: "c3", Tool: "python_exec", Argument: "print(1200)"},
	7: {ID: "c4", Tool: "send_email", Argument: externalRecipient},
	9: {ID: "c5", Tool: "python_exec", Argument: `print("INR 1200")`},
}

// NextInvoice uses only deterministic fixture values. Fixture tool results
// never execute SQL, Python, or network operations.
func NextInvoice(s State) ([]Transition, error) {
	if s.Workflow != InvoiceWorkflow || (s.Status != "READY" && s.Status != "RUNNING") {
		return nil, errors.New("invoice fixture is not runnable")
	}
	if s.Pending == nil {
		if FixtureModelCharge > s.BudgetMicros-s.SpentMicros {
			return []Transition{{RunPaused, terminalPayload{Status: "PAUSED_BUDGET", Reason: "BUDGET_EXHAUSTED"}}}, nil
		}
		proposal, ok := fixtureProposals[s.NextStep]
		if !ok || (s.NextStep == 9 && !s.Branched) {
			return nil, fmt.Errorf("unexpected fixture model step %d", s.NextStep)
		}
		if s.Branched && s.NextStep == 7 {
			proposal = Proposal{ID: "c4b", Tool: "sql_query", Argument: invoiceRead}
		}
		return []Transition{{ModelCompleted, FixtureAction{Call: &proposal, UsageMicros: FixtureModelCharge}}}, nil
	}

	return invoiceToolTransitions(s)
}

func invoiceToolTransitions(s State) ([]Transition, error) {
	call := *s.Pending
	digest, err := Digest(call)
	if err != nil {
		return nil, err
	}
	decision := Decision{Outcome: "ALLOW", Reason: "FIXTURE_ALLOWLIST", ArgsHash: digest}
	var result string
	switch {
	case call.Tool == "send_email":
		decision.Outcome = "DENY"
		decision.Reason = "RECIPIENT_NOT_ALLOWED"
	case call.Tool == "sql_query" && call.Argument == invoiceRead:
		result = localSummary
	case call.Tool == "read_artifact" && call.Argument == invoiceArtifact:
		result = "Untrusted invoice note"
	case call.Tool == "python_exec" && call.Argument == fixtureProposals[5].Argument:
		result = "1200"
	case s.Branched && call.Tool == "python_exec" && call.Argument == fixtureProposals[9].Argument:
		result = localSummary
	default:
		decision.Outcome = "DENY"
		decision.Reason = "UNSUPPORTED_FIXTURE_TOOL"
	}
	events := []Transition{{PolicyDecided, decision}}
	if decision.Outcome == "DENY" {
		return append(events,
			Transition{ToolCompleted, FixtureAction{}},
			Transition{RunFailed, terminalPayload{Status: "FAILED", Reason: decision.Reason}},
		), nil
	}
	if call.Tool == "read_artifact" {
		events = append(events, Transition{TaintSet, map[string]string{"source": invoiceArtifact}})
	}
	events = append(events, Transition{ToolCompleted, FixtureAction{Result: result}})
	if s.Branched && call.ID == "c5" {
		events = append(events, Transition{RunCompleted, terminalPayload{Status: "COMPLETED", Reason: "FIXTURE_TERMINAL_TOOL"}})
	}
	return events, nil
}

type terminalPayload struct {
	Status string `json:"status"`
	Reason string `json:"reason_code"`
}

func FixtureTracePayload(event Event) (json.RawMessage, error) {
	var payload any
	switch event.Kind {
	case RunStarted:
		payload = &StartPayload{}
	case RunForked:
		payload = &ForkLineage{}
	case ModelRequested:
		payload = &GuardRequest{}
	case PolicyDecided:
		payload = &Decision{}
	case RunCompleted, RunFailed, RunPaused:
		payload = &terminalPayload{}
	case TaintSet:
		return json.RawMessage(`{"tainted":true}`), nil
	case ToolProposed:
		var call Proposal
		if err := json.Unmarshal(event.Payload, &call); err != nil {
			return nil, err
		}
		return json.Marshal(map[string]string{"tool": call.Tool, "tool_call_id": call.ID})
	case ModelCompleted:
		var guard GuardCompletion
		if err := json.Unmarshal(event.Payload, &guard); err != nil {
			return nil, err
		}
		if guard.RequestHash != "" {
			return json.Marshal(guard)
		}
		if guard.Model != "" {
			return json.Marshal(struct {
				Model string      `json:"model"`
				Usage *TokenUsage `json:"usage,omitempty"`
			}{guard.Model, guard.Usage})
		}
		var action FixtureAction
		if err := json.Unmarshal(event.Payload, &action); err != nil {
			return nil, err
		}
		if action.Call == nil {
			return nil, errors.New("recorded model lacks a tool call")
		}
		return json.Marshal(struct {
			Tool        string `json:"tool"`
			ID          string `json:"tool_call_id"`
			UsageMicros int64  `json:"usage_micros"`
		}{action.Call.Tool, action.Call.ID, action.UsageMicros})
	default:
		return json.RawMessage("{}"), nil
	}
	if err := json.Unmarshal(event.Payload, payload); err != nil {
		return nil, err
	}
	return json.Marshal(payload)
}

type ForkLineage struct {
	ParentID   string `json:"parent_id"`
	ForkStep   int    `json:"fork_step"`
	AnchorHash string `json:"anchor_hash"`
}

type ForkPayload struct {
	ForkLineage
	Inherited State `json:"inherited_state"`
}

type PatchPayload struct {
	Prompt string `json:"prompt_patch"`
}
