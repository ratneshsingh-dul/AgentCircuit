package runtime

import (
	"encoding/json"
	"errors"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
)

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
	return Decision{Outcome: rule.Outcome, Reason: rule.Reason, ArgsHash: digest, Binding: &PolicyBinding{
		Version: broker.PolicyVersion, SessionPolicy: s.PolicyHash, CallID: s.Pending.ID, Tool: s.Pending.Tool,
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
		return nil
	}
	auth := broker.AuthorizeInvoice(s.Pending.Tool, s.Pending.Argument, s.Branched)
	expected, err := invoiceDecision(*s, auth.Rule)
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
