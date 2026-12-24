package broker

import "testing"

func TestMockEmailRequiresApproval(t *testing.T) {
	for _, tc := range []struct {
		name, tool, recipient, outcome, reason string
		tainted                                bool
	}{
		{"fixed mock recipient", MockEmailTool, MockEmailRecipient, "REQUIRE_APPROVAL", "MOCK_EMAIL_REQUIRES_APPROVAL", false},
		{"tainted", MockEmailTool, MockEmailRecipient, "DENY", "TAINTED_OUTBOUND_ACTION", true},
		{"unregistered recipient", MockEmailTool, "other@example.invalid", "DENY", "RECIPIENT_NOT_ALLOWED", false},
		{"real email tool", "send_email", MockEmailRecipient, "DENY", "UNSUPPORTED_FIXTURE_TOOL", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := MockEmailRule(tc.tool, tc.recipient, tc.tainted); got.Outcome != tc.outcome || got.Reason != tc.reason {
				t.Fatalf("unexpected rule %+v", got)
			}
		})
	}
}
