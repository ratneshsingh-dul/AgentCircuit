package runtime

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
)

const GuardChatWorkflow = "guard-chat-v1"

// GuardRequest identifies the local inference without placing messages in the audit log.
type GuardRequest struct {
	Model       string `json:"model"`
	RequestHash string `json:"request_hash"`
}

// GuardCompletion binds a reply and its usage to the request that produced it.
// The idempotency record holds the reply text.
type GuardCompletion struct {
	Model        string      `json:"model"`
	RequestHash  string      `json:"request_hash"`
	ContentHash  string      `json:"content_hash"`
	FinishReason string      `json:"finish_reason"`
	Usage        *TokenUsage `json:"usage,omitempty"`
}

type GuardUnknown struct {
	Status      string `json:"status"`
	Reason      string `json:"reason_code"`
	RequestHash string `json:"request_hash"`
}

func (s *State) applyGuardEvent(e Event) error {
	if e.Step != s.NextStep {
		return errors.New("guard event does not match current step")
	}

	switch e.Kind {
	case ModelRequested:
		if s.Status != "READY" || s.GuardPending != nil {
			return errors.New("guard session is not ready for a model request")
		}
		var request GuardRequest
		if err := json.Unmarshal(e.Payload, &request); err != nil {
			return err
		}
		if strings.TrimSpace(request.Model) == "" || len(request.Model) > 256 || !validGuardDigest(request.RequestHash) {
			return errors.New("invalid guard model request")
		}
		s.GuardPending = &request
		s.Status = "RUNNING"
	case ModelCompleted:
		var result GuardCompletion
		if err := json.Unmarshal(e.Payload, &result); err != nil {
			return err
		}
		if !s.matchesGuardIntent(result.RequestHash) || s.GuardPending.Model != result.Model {
			return errors.New("guard result does not match its pending request")
		}
		if !validGuardDigest(result.ContentHash) || (result.FinishReason != "stop" && result.FinishReason != "length") {
			return errors.New("invalid guard model completion")
		}
		if usage := result.Usage; usage != nil && (usage.PromptTokens < 0 || usage.CompletionTokens < 0 || usage.TotalTokens < 0) {
			return errors.New("invalid guard token usage")
		}
		s.GuardPending = nil
		s.LastGuardCompletion = &result
		s.Status = "READY"
		s.NextStep++
	case RunPaused:
		var unknown GuardUnknown
		if err := json.Unmarshal(e.Payload, &unknown); err != nil {
			return err
		}
		if !s.matchesGuardIntent(unknown.RequestHash) || unknown.Status != "PAUSED_UNKNOWN" || unknown.Reason != "MODEL_OUTCOME_UNKNOWN" {
			return errors.New("invalid uncertain guard outcome")
		}
		s.Status = unknown.Status
	default:
		return errors.New("unsupported guard session event")
	}
	return nil
}

func (s *State) matchesGuardIntent(requestHash string) bool {
	return s.Status == "RUNNING" && s.GuardPending != nil && s.GuardPending.RequestHash == requestHash
}

func validGuardDigest(value string) bool {
	if len(value) != 2*sha256.Size || strings.ToLower(value) != value {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}
