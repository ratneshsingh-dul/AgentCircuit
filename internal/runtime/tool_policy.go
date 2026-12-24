package runtime

import (
	"encoding/json"
	"errors"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
)

type toolIntent struct {
	DecisionHash string `json:"decision_hash"`
}

func (s *State) applyToolIntent(event Event) error {
	if s.NextStep != event.Step || !s.canRecordToolIntent() || s.PendingToolIntent {
		return errors.New("tool intent requires one allowed policy decision")
	}
	var intent toolIntent
	if err := json.Unmarshal(event.Payload, &intent); err != nil {
		return err
	}
	hash, err := Digest(*s.PendingPolicy)
	if err != nil {
		return err
	}
	if intent.DecisionHash != hash {
		return errors.New("tool intent does not match policy decision")
	}
	s.PendingToolIntent = true
	return nil
}

func (s *State) canRecordToolIntent() bool {
	return s.PendingPolicy != nil && (s.PendingPolicy.Outcome == "ALLOW" ||
		(s.PendingPolicy.Outcome == "REQUIRE_APPROVAL" && s.PendingApproval != nil && s.ApprovalGranted && s.Status == "RUNNING"))
}

func (s *State) verifyToolCompletion(action FixtureAction) error {
	if s.PendingPolicy == nil {
		if action.DecisionHash != "" || s.Workflow == ApprovalWorkflow {
			return errors.New("tool completion has no matching policy decision")
		}
		return nil
	}
	hash, err := Digest(*s.PendingPolicy)
	if err != nil {
		return err
	}
	if action.DecisionHash != hash {
		return errors.New("tool completion does not match policy decision")
	}
	if s.PendingPolicy.Outcome == "DENY" && action.Result != "" {
		return errors.New("denied tool returned a result")
	}
	if s.PendingPolicy.Outcome == "ALLOW" && !s.PendingToolIntent {
		return errors.New("allowed tool completion requires a recorded intent")
	}
	if s.PendingPolicy.Outcome == "REQUIRE_APPROVAL" && (!s.canRecordToolIntent() ||
		!s.PendingToolIntent || action.Result != broker.MockEmailRecorded) {
		return errors.New("mock email result requires approval and dispatch intent")
	}
	if s.PendingPolicy.Outcome == "ALLOW" && s.PendingPolicy.Binding.Tool == "read_artifact" && !s.Tainted {
		return errors.New("untrusted artifact result requires taint")
	}
	return nil
}

type PolicyBinding struct {
	Version       string `json:"version"`
	SessionPolicy string `json:"session_policy"`
	CallID        string `json:"call_id"`
	Tool          string `json:"tool"`
	Tainted       bool   `json:"tainted"`
	Branched      bool   `json:"branched"`
}

func invoiceDecision(s State, rule broker.Rule) (Decision, error) {
	digest, err := Digest(*s.Pending)
	if err != nil {
		return Decision{}, err
	}
	version := broker.PolicyVersion
	if s.Workflow == ApprovalWorkflow {
		version = broker.MockEmailPolicyVersion
	}
	return Decision{Outcome: rule.Outcome, Reason: rule.Reason, ArgsHash: digest, Binding: &PolicyBinding{
		Version: version, SessionPolicy: s.PolicyHash, CallID: s.Pending.ID, Tool: s.Pending.Tool,
		Tainted: s.Tainted, Branched: s.Branched,
	}}, nil
}

func (s *State) applyPolicyDecision(event Event) error {
	if s.Pending == nil || s.NextStep != event.Step || s.PendingPolicy != nil {
		return errors.New("decision without a matching proposal")
	}
	var decision Decision
	if err := json.Unmarshal(event.Payload, &decision); err != nil {
		return err
	}
	if decision.Binding == nil {
		// Older histories contain a decision without a policy binding.
		if s.Workflow == ApprovalWorkflow {
			return errors.New("approval workflow requires a bound decision")
		}
		return nil
	}
	rule := broker.AuthorizeInvoice(s.Pending.Tool, s.Pending.Argument, s.Branched).Rule
	if s.Workflow == ApprovalWorkflow {
		rule = approvalToolRule(*s)
	}
	expected, err := invoiceDecision(*s, rule)
	if err != nil {
		return err
	}
	if decision.Outcome != expected.Outcome || decision.Reason != expected.Reason ||
		decision.ArgsHash != expected.ArgsHash || *decision.Binding != *expected.Binding {
		return errors.New("tool decision does not match the recorded policy context")
	}
	s.PendingPolicy = &decision
	return nil
}
