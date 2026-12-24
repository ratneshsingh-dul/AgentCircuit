package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
)

const (
	SchemaVersion       = 1
	RunStarted          = "RunStarted"
	RunForked           = "RunForked"
	ModelRequested      = "ModelRequested"
	ModelCompleted      = "ModelCompleted"
	ToolProposed        = "ToolProposed"
	PolicyDecided       = "PolicyDecided"
	ToolIntent          = "ToolIntent"
	ToolCompleted       = "ToolCompleted"
	ApprovalRequested   = "ApprovalRequested"
	ApprovalResolved    = "ApprovalResolved"
	BudgetReserved      = "BudgetReserved"
	BudgetSettled       = "BudgetSettled"
	BudgetReleased      = "BudgetReleased"
	BudgetAdjusted      = "BudgetAdjusted"
	TaintSet            = "TaintSet"
	BoundaryPatched     = "BoundaryPatched"
	CheckpointCommitted = "CheckpointCommitted"
	RunPaused           = "RunPaused"
	RunCompleted        = "RunCompleted"
	RunFailed           = "RunFailed"
	RunCancelled        = "RunCancelled"
)

var GenesisHash = strings.Repeat("0", 64)

type Event struct {
	Seq      int64           `json:"seq"`
	Step     int             `json:"step_index"`
	Kind     string          `json:"kind"`
	Version  int             `json:"schema_version"`
	Payload  json.RawMessage `json:"payload"`
	PrevHash string          `json:"prev_hash"`
	Hash     string          `json:"event_hash"`
}

func Digest(v any) (string, error) {
	data, err := json.Marshal(v)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:]), nil
}

// Seal hashes an event using sorted JSON object keys and exact JSON numbers.
// PostgreSQL JSONB can reorder object keys, so hash the decoded payload.
func (e *Event) Seal() error {
	dec := json.NewDecoder(strings.NewReader(string(e.Payload)))
	dec.UseNumber()
	var payload any
	if err := dec.Decode(&payload); err != nil {
		return fmt.Errorf("decode canonical event payload: %w", err)
	}
	var err error
	e.Hash, err = Digest(struct {
		Seq      int64  `json:"seq"`
		Step     int    `json:"step_index"`
		Kind     string `json:"kind"`
		Version  int    `json:"schema_version"`
		Payload  any    `json:"payload"`
		PrevHash string `json:"prev_hash"`
	}{e.Seq, e.Step, e.Kind, e.Version, payload, e.PrevHash})
	return err
}

func VerifyChain(events []Event) error {
	prev := GenesisHash
	for i, event := range events {
		if event.Seq != int64(i+1) || event.PrevHash != prev {
			return fmt.Errorf("event sequence or predecessor mismatch at %d", event.Seq)
		}
		if event.Version != SchemaVersion {
			return fmt.Errorf("unsupported event schema version %d", event.Version)
		}
		expected := event.Hash
		if err := event.Seal(); err != nil {
			return err
		}
		if event.Hash != expected {
			return fmt.Errorf("event hash mismatch at %d", event.Seq)
		}
		prev = expected
	}
	return nil
}

type StartPayload struct {
	Mode         string `json:"mode"`
	Workflow     string `json:"workflow_version"`
	PolicyHash   string `json:"policy_hash"`
	BudgetMicros int64  `json:"budget_micros"`
}

type State struct {
	Mode                string           `json:"mode"`
	Workflow            string           `json:"workflow_version"`
	PolicyHash          string           `json:"policy_hash"`
	Status              string           `json:"status"`
	NextStep            int              `json:"next_step"`
	BudgetMicros        int64            `json:"budget_micros"`
	Tainted             bool             `json:"tainted"`
	SpentMicros         int64            `json:"spent_micros,omitempty"`
	ModelBudget         *ModelBudget     `json:"model_budget,omitempty"`
	Pending             *Proposal        `json:"pending,omitempty"`
	PendingPolicy       *Decision        `json:"pending_policy,omitempty"`
	PendingToolIntent   bool             `json:"pending_tool_intent,omitempty"`
	PendingApproval     *ApprovalRequest `json:"pending_approval,omitempty"`
	ApprovalGranted     bool             `json:"approval_granted,omitempty"`
	Result              string           `json:"result,omitempty"`
	Branched            bool             `json:"branched,omitempty"`
	GuardPending        *GuardRequest    `json:"guard_pending,omitempty"`
	LastGuardCompletion *GuardCompletion `json:"last_guard_completion,omitempty"`
}

func Reduce(events []Event) (State, error) {
	var state State
	if len(events) == 0 {
		return state, errors.New("missing run history")
	}
	if err := VerifyChain(events); err != nil {
		return state, err
	}
	for _, event := range events {
		if err := state.Apply(event); err != nil {
			return State{}, fmt.Errorf("apply event %d: %w", event.Seq, err)
		}
	}
	return state, nil
}

func (s *State) Apply(event Event) error {
	switch event.Kind {
	case RunStarted:
		if s.NextStep != 0 || event.Seq != 1 || event.Step != 0 {
			return errors.New("invalid RunStarted boundary")
		}
		var p StartPayload
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		*s = State{Mode: p.Mode, Workflow: p.Workflow, PolicyHash: p.PolicyHash,
			BudgetMicros: p.BudgetMicros, Status: "READY", NextStep: 1}
		return nil
	case RunForked:
		var p ForkPayload
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		hash, err := Digest(p.Inherited)
		if err != nil || hash != p.AnchorHash || s.NextStep != 0 || event.Seq != 1 ||
			event.Step != p.ForkStep-1 || event.Step+1 != p.Inherited.NextStep ||
			p.Inherited.Mode != "MANAGED" {
			return errors.New("unverified fork state")
		}
		*s = p.Inherited
		s.Status = "READY"
		s.SpentMicros = 0
		s.Branched = true
		return nil
	}
	if s.NextStep == 0 {
		return errors.New("event precedes run start")
	}
	if s.Mode == "GUARD_ONLY" {
		return s.applyGuardEvent(event)
	}
	switch event.Kind {
	case BudgetReserved, BudgetSettled, BudgetReleased:
		return s.applyBudgetEvent(event)
	case ApprovalRequested, ApprovalResolved:
		return s.applyApproval(event)
	case BoundaryPatched:
		var p PatchPayload
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		if !s.Branched || s.NextStep != event.Step || p.Prompt == "" || s.PendingPolicy != nil || s.ModelBudget != nil {
			return errors.New("invalid branch patch")
		}
		s.Pending = nil
	case TaintSet:
		if s.PendingPolicy != nil && (!s.PendingToolIntent || s.NextStep != event.Step ||
			s.PendingPolicy.Binding.Tool != "read_artifact") {
			return errors.New("taint event requires authorized artifact access")
		}
		s.Tainted = true
	case ToolProposed:
		if s.NextStep != 1 || event.Step != 1 || s.Pending != nil || s.Status != "READY" {
			return errors.New("unexpected fixture tool proposal")
		}
		var call Proposal
		if err := json.Unmarshal(event.Payload, &call); err != nil {
			return err
		}
		switch s.Workflow {
		case LocalInvoiceWorkflow:
			if call.ID != "local-invoice-read" || call.Tool != "sql_query" || call.Argument != invoiceRead {
				return errors.New("invalid local invoice tool proposal")
			}
		case ApprovalWorkflow:
			if call.ID != approvalCallID || call.Tool != broker.MockEmailTool || call.Argument != broker.MockEmailRecipient {
				return errors.New("invalid mock email proposal")
			}
		default:
			return errors.New("workflow does not accept tool proposals")
		}
		s.Pending = &call
	case PolicyDecided:
		return s.applyPolicyDecision(event)
	case ToolIntent:
		return s.applyToolIntent(event)
	case ModelCompleted, ToolCompleted:
		if s.NextStep != event.Step || (s.Status != "READY" && s.Status != "RUNNING") {
			return errors.New("action outside runnable boundary")
		}
		if event.Kind == ModelCompleted && s.Workflow == LocalInvoiceWorkflow {
			var completion LocalCompletion
			if err := json.Unmarshal(event.Payload, &completion); err != nil {
				return err
			}
			if !validLocalCompletion(*s, completion) {
				return errors.New("invalid local completion")
			}
			s.Result = completion.Summary
			s.NextStep++
			return nil
		}
		var p FixtureAction
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		if event.Kind == ModelCompleted {
			if s.Pending != nil || p.Call == nil || p.DecisionHash != "" || p.UsageMicros < 0 || p.UsageMicros > s.BudgetMicros-s.SpentMicros {
				return errors.New("invalid model completion")
			}
			if s.ModelBudget != nil && s.ModelBudget.Micros != p.UsageMicros {
				return errors.New("model charge does not match its reservation")
			}
			s.Pending = p.Call
			s.SpentMicros += p.UsageMicros
		} else {
			if s.Pending == nil || p.Call != nil || p.UsageMicros != 0 {
				return errors.New("invalid tool completion")
			}
			if err := s.verifyToolCompletion(p); err != nil {
				return err
			}
			s.PendingPolicy = nil
			s.PendingToolIntent = false
			s.PendingApproval = nil
			s.ApprovalGranted = false
			s.Pending = nil
			s.Result = p.Result
		}
		s.NextStep++
		s.Status = "RUNNING"
	case RunPaused, RunCompleted, RunFailed:
		if s.ModelBudget != nil {
			return errors.New("active budget reservation at terminal boundary")
		}
		if s.PendingPolicy != nil {
			return errors.New("tool policy decision has no completion")
		}
		var p terminalPayload
		if err := json.Unmarshal(event.Payload, &p); err != nil {
			return err
		}
		expected := map[string]string{RunPaused: "PAUSED_BUDGET", RunCompleted: "COMPLETED", RunFailed: "FAILED"}
		if expected[event.Kind] != p.Status || s.Status != "RUNNING" && s.Status != "READY" {
			return errors.New("invalid terminal transition")
		}
		s.Status = p.Status
	default:
		return fmt.Errorf("reducer does not support event kind %q", event.Kind)
	}
	return nil
}
