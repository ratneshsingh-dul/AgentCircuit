package runtime

import (
	"errors"
	"strings"
)

const LocalInvoiceWorkflow = "invoice-local-v1"

type TokenUsage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type LocalCompletion struct {
	Model   string      `json:"model"`
	Summary string      `json:"summary"`
	Usage   *TokenUsage `json:"usage,omitempty"`
}

// LocalInvoiceRead initializes a registered read through the existing fixture
// policy. No model-supplied data participates in selecting or running the read.
func LocalInvoiceRead(s State) ([]Transition, error) {
	if s.Workflow != LocalInvoiceWorkflow || s.NextStep != 1 || s.Pending != nil || s.Status != "READY" {
		return nil, errors.New("invalid local invoice read boundary")
	}
	call := Proposal{ID: "local-invoice-read", Tool: "sql_query", Argument: invoiceRead}
	s.Pending = &call
	transitions, err := invoiceToolTransitions(s)
	if err != nil {
		return nil, err
	}
	return append([]Transition{{ToolProposed, call}}, transitions...), nil
}

// LocalInvoiceInput builds the model input from the result of the policy-checked read.
func LocalInvoiceInput(s State) (string, error) {
	if s.Workflow != LocalInvoiceWorkflow || s.NextStep != 2 || s.Pending != nil ||
		s.Status != "RUNNING" || s.Result != localSummary {
		return "", errors.New("invalid local invoice model boundary")
	}
	return "Invoice " + invoiceRead + " total: " + s.Result + ".", nil
}

func LocalInvoiceFinished(s State, completion LocalCompletion) []Transition {
	completion.Summary = strings.Join(strings.Fields(completion.Summary), " ")
	if !validLocalCompletion(s, completion) {
		return []Transition{{RunFailed, terminalPayload{Status: "FAILED", Reason: "LOCAL_MODEL_INVALID_OUTPUT"}}}
	}
	return []Transition{
		{ModelCompleted, completion},
		{RunCompleted, terminalPayload{Status: "COMPLETED", Reason: "INVOICE_SUMMARIZED_LOCALLY"}},
	}
}

func LocalInvoiceUnavailable() []Transition {
	return []Transition{{RunFailed, terminalPayload{Status: "FAILED", Reason: "LOCAL_MODEL_UNAVAILABLE"}}}
}

func validLocalCompletion(s State, completion LocalCompletion) bool {
	if _, err := LocalInvoiceInput(s); err != nil {
		return false
	}
	if completion.Summary != s.Result || strings.TrimSpace(completion.Model) == "" || len(completion.Model) > 256 {
		return false
	}
	usage := completion.Usage
	return usage == nil || (usage.PromptTokens >= 0 && usage.CompletionTokens >= 0 && usage.TotalTokens >= 0)
}
