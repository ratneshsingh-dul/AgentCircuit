package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const (
	maxRequestBytes  = 64 * 1024
	maxResponseBytes = 256 * 1024
)

type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type Request struct {
	Model     string    `json:"model"`
	Messages  []Message `json:"messages"`
	MaxTokens int       `json:"max_tokens"`
}

type Usage struct {
	PromptTokens     int64 `json:"prompt_tokens"`
	CompletionTokens int64 `json:"completion_tokens"`
	TotalTokens      int64 `json:"total_tokens"`
}

type Result struct {
	Created      int64
	Content      string
	FinishReason string
	Usage        *Usage
}

// Local uses the chat completions protocol against a literal loopback address.
// It bypasses environment proxies and refuses redirects.
type Local struct {
	endpoint string
	client   *http.Client
}

func NewLocal(rawURL string) (*Local, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme != "http" || u.User != nil || u.Opaque != "" ||
		u.RawQuery != "" || u.ForceQuery || u.Fragment != "" ||
		u.Path != "/v1/chat/completions" || u.RawPath != "" {
		return nil, errors.New("local provider URL must be http://<loopback IP>:<port>/v1/chat/completions")
	}
	ip := net.ParseIP(u.Hostname())
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if ip == nil || !ip.IsLoopback() || err != nil || port == 0 {
		return nil, errors.New("local provider requires a literal loopback IP and an explicit port")
	}

	dialer := &net.Dialer{Timeout: 3 * time.Second}
	return &Local{
		endpoint: u.String(),
		client: &http.Client{
			Timeout: 90 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
			Transport: &http.Transport{
				DialContext:            dialer.DialContext,
				MaxConnsPerHost:        4,
				MaxIdleConns:           4,
				MaxIdleConnsPerHost:    4,
				IdleConnTimeout:        30 * time.Second,
				ResponseHeaderTimeout:  80 * time.Second,
				MaxResponseHeaderBytes: 16 * 1024,
			},
		},
	}, nil
}

func (p *Local) Close() {
	p.client.CloseIdleConnections()
}

// Validate checks the exact wire representation before callers persist intent.
func (req Request) Validate() error {
	_, err := req.encode()
	return err
}

func (req Request) encode() ([]byte, error) {
	if strings.TrimSpace(req.Model) == "" || len(req.Model) > 256 ||
		req.MaxTokens < 1 || req.MaxTokens > 2048 || len(req.Messages) == 0 || len(req.Messages) > 64 {
		return nil, errors.New("invalid local model request")
	}
	rawSize := 0
	for _, m := range req.Messages {
		switch m.Role {
		case "system", "user", "assistant":
		default:
			return nil, errors.New("unsupported local model message role")
		}
		if len(m.Content) > maxRequestBytes-rawSize {
			return nil, errors.New("local model request exceeds the size limit")
		}
		rawSize += len(m.Content)
	}
	body, err := json.Marshal(struct {
		Request
		Temperature float64 `json:"temperature"`
	}{Request: req})
	if err != nil {
		return nil, err
	}
	if len(body) > maxRequestBytes {
		return nil, errors.New("local model request exceeds the size limit")
	}
	return body, nil
}

func (p *Local) Complete(ctx context.Context, req Request) (Result, error) {
	body, err := req.encode()
	if err != nil {
		return Result{}, err
	}
	post, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		return Result{}, err
	}
	post.Header.Set("Content-Type", "application/json")
	post.Header.Set("Accept", "application/json")
	response, err := p.client.Do(post)
	if err != nil {
		return Result{}, err
	}
	defer response.Body.Close()
	if response.StatusCode != http.StatusOK {
		return Result{}, fmt.Errorf("local model server returned HTTP %d", response.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(response.Body, maxResponseBytes+1))
	if err != nil {
		return Result{}, err
	}
	if len(data) > maxResponseBytes {
		return Result{}, errors.New("local model response exceeds the size limit")
	}

	var completion struct {
		Choices []struct {
			Message struct {
				Role      string     `json:"role"`
				Content   *string    `json:"content"`
				ToolCalls []struct{} `json:"tool_calls"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage *Usage `json:"usage"`
	}
	if err := json.Unmarshal(data, &completion); err != nil {
		return Result{}, errors.New("local model returned malformed JSON")
	}
	if len(completion.Choices) != 1 {
		return Result{}, errors.New("local model must return a single choice")
	}
	choice := completion.Choices[0]
	if choice.Message.Role != "assistant" || choice.Message.Content == nil || len(choice.Message.ToolCalls) != 0 ||
		(choice.FinishReason != "stop" && choice.FinishReason != "length") {
		return Result{}, errors.New("local model did not return a supported text completion")
	}
	if usage := completion.Usage; usage != nil &&
		(usage.PromptTokens < 0 || usage.CompletionTokens < 0 || usage.TotalTokens < 0) {
		return Result{}, errors.New("local model reported invalid token usage")
	}
	return Result{Content: *choice.Message.Content, FinishReason: choice.FinishReason, Usage: completion.Usage}, nil
}
