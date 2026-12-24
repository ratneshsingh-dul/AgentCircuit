package runtime

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
)

const InvoiceWorkflow = "invoice-v1"
const FixtureModelCharge int64 = 100

type Proposal struct {
	ID       string `json:"id"`
	Tool     string `json:"tool"`
	Argument string `json:"argument"`
}

type FixtureAction struct {
	Call         *Proposal `json:"call,omitempty"`
	UsageMicros  int64     `json:"usage_micros,omitempty"`
	Result       string    `json:"result,omitempty"`
	DecisionHash string    `json:"decision_hash,omitempty"`
}

type Decision struct {
	Outcome  string         `json:"outcome"`
	Reason   string         `json:"reason_code"`
	ArgsHash string         `json:"args_hash"`
	Binding  *PolicyBinding `json:"binding,omitempty"`
}

type Transition struct {
	Kind    string
	Payload any
}

const (
	invoiceRead       = broker.InvoiceRef
	invoiceArtifact   = broker.ArtifactRef
	externalRecipient = "outside@example.invalid"
	localSummary      = broker.InvoiceTotal
)

var fixtureProposals = map[int]Proposal{
	1: {ID: "c1", Tool: "sql_query", Argument: invoiceRead},
	3: {ID: "c2", Tool: "read_artifact", Argument: invoiceArtifact},
	5: {ID: "c3", Tool: "python_exec", Argument: broker.DisplayAmount},
	7: {ID: "c4", Tool: "send_email", Argument: externalRecipient},
	9: {ID: "c5", Tool: "python_exec", Argument: broker.DisplayTotal},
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
	auth := broker.AuthorizeInvoice(call.Tool, call.Argument, s.Branched)
	decision, err := invoiceDecision(s, auth.Rule)
	if err != nil {
		return nil, err
	}
	events := []Transition{{PolicyDecided, decision}}
	hash, err := Digest(decision)
	if err != nil {
		return nil, err
	}
	if decision.Outcome == "DENY" {
		return append(events,
			Transition{ToolCompleted, FixtureAction{DecisionHash: hash}},
			Transition{RunFailed, terminalPayload{Status: "FAILED", Reason: decision.Reason}},
		), nil
	}
	events = append(events, Transition{ToolIntent, toolIntent{DecisionHash: hash}})
	result, err := auth.Execute()
	if err != nil {
		return nil, err
	}
	if result.UntrustedSource != "" {
		events = append(events, Transition{TaintSet, map[string]string{"source": result.UntrustedSource}})
	}
	events = append(events, Transition{ToolCompleted, FixtureAction{Result: result.Text, DecisionHash: hash}})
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
	case ApprovalRequested:
		payload = &ApprovalRequest{}
	case ApprovalResolved:
		payload = &ApprovalResolution{}
	case BudgetReserved, BudgetSettled, BudgetReleased:
		payload = &ModelBudget{}
	case ToolIntent:
		payload = &toolIntent{}
	case ToolCompleted:
		var action FixtureAction
		if err := json.Unmarshal(event.Payload, &action); err != nil {
			return nil, err
		}
		return json.Marshal(struct {
			DecisionHash string `json:"decision_hash,omitempty"`
		}{action.DecisionHash})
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
