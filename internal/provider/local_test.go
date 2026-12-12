package provider

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestLocalProviderRejectsNonLocalURLs(t *testing.T) {
	for _, address := range []string{
		"https://api.example.invalid/v1/chat/completions",
		"http://localhost:8080/v1/chat/completions",
		"http://127.0.0.1@api.example.invalid:8080/v1/chat/completions",
		"http://127.0.0.1:8080/v1/chat/completions?token=secret",
		"http://127.0.0.1:8080/v1/chat/completions#fragment",
		"http://0.0.0.0:8080/v1/chat/completions",
	} {
		if _, err := NewLocal(address); err == nil {
			t.Errorf("accepted invalid endpoint %s", address)
		}
	}
}

func TestLocalProviderCompletesWithoutCredentials(t *testing.T) {
	// The endpoint should still be reachable when the shell has a proxy configured.
	t.Setenv("HTTP_PROXY", "http://127.0.0.1:1")
	local := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Method != http.MethodPost {
			t.Error("unexpected request")
		}
		if r.Header.Get("Authorization") != "" {
			t.Error("request unexpectedly included credentials")
		}
		body, err := io.ReadAll(r.Body)
		if err != nil || !strings.Contains(string(body), `"model":"fixture"`) {
			t.Error("missing local model selection")
		}
		_, _ = io.WriteString(w, `{"choices":[{"message":{"role":"assistant","content":"ready"},"finish_reason":"stop"}],"usage":{"prompt_tokens":3,"completion_tokens":1,"total_tokens":4}}`)
	}))
	defer local.Close()
	client, err := NewLocal(local.URL + "/v1/chat/completions")
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	result, err := client.Complete(context.Background(), testRequest())
	if err != nil {
		t.Fatal(err)
	}
	if result.Content != "ready" || result.Usage == nil || result.Usage.TotalTokens != 4 {
		t.Fatalf("unexpected response: %+v", result)
	}
}

func TestLocalProviderRefusesRedirectsAndOversizedResponses(t *testing.T) {
	for name, scenario := range map[string]struct {
		handler   http.HandlerFunc
		wantError string
	}{
		"redirect": {handler: func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, "https://api.example.invalid/v1/chat/completions", http.StatusTemporaryRedirect)
		}, wantError: "HTTP 307"},
		"oversized": {handler: func(w http.ResponseWriter, _ *http.Request) {
			_, _ = io.WriteString(w, strings.Repeat("x", maxResponseBytes+1))
		}, wantError: "response exceeds the size limit"},
	} {
		t.Run(name, func(t *testing.T) {
			server := httptest.NewServer(scenario.handler)
			defer server.Close()
			client, err := NewLocal(server.URL + "/v1/chat/completions")
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			if _, err := client.Complete(context.Background(), testRequest()); err == nil || !strings.Contains(err.Error(), scenario.wantError) {
				t.Fatalf("unexpected provider error: %v", err)
			}
		})
	}
}

func testRequest() Request {
	return Request{Model: "fixture", Messages: []Message{{Role: "user", Content: "Ready?"}}, MaxTokens: 16}
}

func TestRequestValidationChecksEncodedSize(t *testing.T) {
	req := testRequest()
	if err := req.Validate(); err != nil {
		t.Fatal(err)
	}
	req.Messages[0].Content = strings.Repeat("<", maxRequestBytes/2)
	if err := req.Validate(); err == nil {
		t.Fatal("accepted an oversized encoded request")
	}
	req.Messages[0] = Message{Role: "tool", Content: "untrusted tool response"}
	if err := req.Validate(); err == nil {
		t.Fatal("accepted a tool response on the text-only adapter")
	}
}
