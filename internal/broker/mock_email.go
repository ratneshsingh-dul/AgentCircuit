package broker

const (
	MockEmailTool          = "mock_email"
	MockEmailRecipient     = "invoice-review@example.invalid"
	MockEmailPolicyVersion = "invoice-mock-email-v1"
	MockEmailRecorded      = "MOCK_EMAIL_RECORDED"
)

// MockEmailRule is the fixed policy for writing an email receipt to the local
// ledger. The mock tool never opens a connection to an email provider.
func MockEmailRule(tool, recipient string, tainted bool) Rule {
	switch {
	case tool != MockEmailTool:
		return Rule{Outcome: "DENY", Reason: "UNSUPPORTED_FIXTURE_TOOL"}
	case recipient != MockEmailRecipient:
		return Rule{Outcome: "DENY", Reason: "RECIPIENT_NOT_ALLOWED"}
	case tainted:
		return Rule{Outcome: "DENY", Reason: "TAINTED_OUTBOUND_ACTION"}
	default:
		return Rule{Outcome: "REQUIRE_APPROVAL", Reason: "MOCK_EMAIL_REQUIRES_APPROVAL"}
	}
}
