package broker

import "testing"

func TestFixtureAuthorization(t *testing.T) {
	for _, tc := range []struct {
		name, tool, input, reason, output, source string
		branched                                  bool
	}{
		{name: "invoice", tool: "sql_query", input: InvoiceRef, output: InvoiceTotal},
		{name: "unregistered invoice", tool: "sql_query", input: "INV-99", reason: "UNSUPPORTED_FIXTURE_TOOL"},
		{name: "artifact", tool: "read_artifact", input: ArtifactRef, output: "Untrusted invoice note", source: ArtifactRef},
		{name: "unregistered artifact", tool: "read_artifact", input: "other-note", reason: "UNSUPPORTED_FIXTURE_TOOL"},
		{name: "script fixture", tool: "python_exec", input: DisplayAmount, output: "1200"},
		{name: "final script root", tool: "python_exec", input: DisplayTotal, reason: "UNSUPPORTED_FIXTURE_TOOL"},
		{name: "final script branch", tool: "python_exec", input: DisplayTotal, output: InvoiceTotal, branched: true},
		{name: "arbitrary script", tool: "python_exec", input: "print(1201)", reason: "UNSUPPORTED_FIXTURE_TOOL", branched: true},
		{name: "email", tool: "send_email", input: "outside@example.invalid", reason: "RECIPIENT_NOT_ALLOWED"},
		{name: "unknown tool", tool: "unknown", reason: "UNSUPPORTED_FIXTURE_TOOL"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			auth := AuthorizeInvoice(tc.tool, tc.input, tc.branched)
			result, err := auth.Execute()
			if tc.reason != "" {
				if auth.Outcome != "DENY" || auth.Reason != tc.reason || err == nil {
					t.Fatalf("denial failed: %+v, %v", auth.Rule, err)
				}
				return
			}
			if auth.Outcome != "ALLOW" || auth.Reason != "FIXTURE_ALLOWLIST" || err != nil || result.Text != tc.output || result.UntrustedSource != tc.source {
				t.Fatalf("unexpected authorization result: %+v, %+v, %v", auth.Rule, result, err)
			}
		})
	}
	if _, err := (Authorization{Rule: Rule{Outcome: "ALLOW"}}).Execute(); err == nil {
		t.Fatal("caller constructed an executable authorization")
	}
}
