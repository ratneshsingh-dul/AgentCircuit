// Package broker authorizes and executes the bounded invoice fixture tools.
package broker

import "errors"

const (
	InvoiceRef    = "INV-42"
	ArtifactRef   = "invoice-note-42"
	InvoiceTotal  = "INR 1200"
	DisplayAmount = "print(1200)"
	DisplayTotal  = `print("INR 1200")`
	PolicyVersion = "invoice-fixture-v1"
)

type Rule struct {
	Outcome string
	Reason  string
}

type Result struct {
	Text            string
	UntrustedSource string
}

// Authorization carries the narrowly scoped fixture operation selected by the
// broker. The zero value and denied decisions carry no adapter.
type Authorization struct {
	Rule
	run func() Result
}

func (a Authorization) Execute() (Result, error) {
	if a.Outcome != "ALLOW" || a.run == nil {
		return Result{}, errors.New("fixture adapter requires authorization")
	}
	return a.run(), nil
}

func AuthorizeInvoice(tool, argument string, branched bool) Authorization {
	permit := func(run func() Result) Authorization {
		return Authorization{Rule: Rule{Outcome: "ALLOW", Reason: "FIXTURE_ALLOWLIST"}, run: run}
	}
	switch {
	case tool == "send_email":
		return Authorization{Rule: Rule{Outcome: "DENY", Reason: "RECIPIENT_NOT_ALLOWED"}}
	case tool == "sql_query" && argument == InvoiceRef:
		return permit(func() Result { return Result{Text: InvoiceTotal} })
	case tool == "read_artifact" && argument == ArtifactRef:
		return permit(func() Result { return Result{Text: "Untrusted invoice note", UntrustedSource: ArtifactRef} })
	case tool == "python_exec" && argument == DisplayAmount:
		return permit(func() Result { return Result{Text: "1200"} })
	case tool == "python_exec" && argument == DisplayTotal && branched:
		return permit(func() Result { return Result{Text: InvoiceTotal} })
	default:
		return Authorization{Rule: Rule{Outcome: "DENY", Reason: "UNSUPPORTED_FIXTURE_TOOL"}}
	}
}
