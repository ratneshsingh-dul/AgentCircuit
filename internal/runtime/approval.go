package runtime

import (
	"encoding/json"
	"errors"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
)

const ApprovalWorkflow = "invoice-approval-v1"
const approvalCallID = "mock-email"

type ApprovalRequest struct {
	ID           string    `json:"approval_id"`
	DecisionHash string    `json:"decision_hash"`
	ArgsHash     string    `json:"args_hash"`
	PolicyHash   string    `json:"policy_hash"`
	ExpiresAt    time.Time `json:"expires_at"`
}

type ApprovalResolution struct {
	ID           string    `json:"approval_id"`
	DecisionHash string    `json:"decision_hash"`
	Outcome      string    `json:"outcome"`
	Actor        string    `json:"actor"`
	ResolvedAt   time.Time `json:"resolved_at"`
}

func MockEmailProposal(s State, id string, expires time.Time) ([]Transition, ApprovalRequest, error) {
	if s.Workflow != ApprovalWorkflow || s.Status != "READY" || s.NextStep != 1 || s.Pending != nil {
		return nil, ApprovalRequest{}, errors.New("mock email session is not ready")
	}
	call := Proposal{ID: approvalCallID, Tool: broker.MockEmailTool, Argument: broker.MockEmailRecipient}
	s.Pending = &call
	rule := approvalToolRule(s)
	if rule.Outcome != "REQUIRE_APPROVAL" {
		return nil, ApprovalRequest{}, errors.New("mock email is not eligible for approval")
	}
	decision, err := invoiceDecision(s, rule)
	if err != nil {
		return nil, ApprovalRequest{}, err
	}
	hash, err := Digest(decision)
	if err != nil {
		return nil, ApprovalRequest{}, err
	}
	request := ApprovalRequest{ID: id, DecisionHash: hash, ArgsHash: decision.ArgsHash, PolicyHash: s.PolicyHash, ExpiresAt: expires.UTC()}
	return []Transition{{ToolProposed, call}, {PolicyDecided, decision}, {ApprovalRequested, request}}, request, nil
}

func MockEmailResolution(resolution ApprovalResolution) []Transition {
	result := []Transition{{ApprovalResolved, resolution}}
	if resolution.Outcome == "APPROVED" {
		result = append(result,
			Transition{ToolIntent, toolIntent{DecisionHash: resolution.DecisionHash}},
			Transition{ToolCompleted, FixtureAction{Result: broker.MockEmailRecorded, DecisionHash: resolution.DecisionHash}},
			Transition{RunCompleted, terminalPayload{Status: "COMPLETED", Reason: broker.MockEmailRecorded}},
		)
	}
	return result
}

func approvalToolRule(s State) broker.Rule {
	return broker.MockEmailRule(s.Pending.Tool, s.Pending.Argument, s.Tainted)
}

func (s *State) applyApproval(event Event) error {
	if s.Workflow != ApprovalWorkflow || s.NextStep != event.Step || s.Pending == nil || s.PendingPolicy == nil ||
		s.PendingPolicy.Outcome != "REQUIRE_APPROVAL" {
		return errors.New("approval event has no matching tool decision")
	}
	switch event.Kind {
	case ApprovalRequested:
		var request ApprovalRequest
		if err := json.Unmarshal(event.Payload, &request); err != nil {
			return err
		}
		hash, err := Digest(*s.PendingPolicy)
		if err != nil {
			return err
		}
		if s.Status != "READY" || s.PendingApproval != nil || request.ID == "" || request.ExpiresAt.IsZero() ||
			request.DecisionHash != hash || request.ArgsHash != s.PendingPolicy.ArgsHash || request.PolicyHash != s.PolicyHash {
			return errors.New("approval request does not match the pending action")
		}
		s.PendingApproval = &request
		s.Status = "PAUSED_APPROVAL"
	case ApprovalResolved:
		var resolution ApprovalResolution
		if err := json.Unmarshal(event.Payload, &resolution); err != nil {
			return err
		}
		request := s.PendingApproval
		if s.Status != "PAUSED_APPROVAL" || request == nil || resolution.ID != request.ID ||
			resolution.DecisionHash != request.DecisionHash || resolution.Actor == "" || resolution.ResolvedAt.IsZero() {
			return errors.New("approval resolution does not match the pending request")
		}
		timely := resolution.ResolvedAt.Before(request.ExpiresAt)
		switch resolution.Outcome {
		case "APPROVED":
			if !timely || approvalToolRule(*s).Outcome != "REQUIRE_APPROVAL" {
				return errors.New("mock email requires current approval")
			}
			s.ApprovalGranted = true
			s.Status = "RUNNING"
		case "REJECTED", "EXPIRED":
			if timely != (resolution.Outcome == "REJECTED") {
				return errors.New("approval resolution does not match expiry")
			}
			s.Pending = nil
			s.PendingPolicy = nil
			s.PendingApproval = nil
			s.Status = "FAILED"
		default:
			return errors.New("unknown approval outcome")
		}
	}
	return nil
}
