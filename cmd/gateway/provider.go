package main

import (
	"context"
	"encoding/hex"
	"errors"
	"log/slog"
	"os"
	"strings"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/api"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

type localProvider struct {
	client *provider.Local
	model  string
}

func configureChat(st *store.Store, local *localProvider, keyHex string) (*store.Store, *api.LocalModel, error) {
	if local == nil {
		return st, nil, nil
	}
	model := &api.LocalModel{ID: local.model, Complete: local.client.Complete}
	if keyHex == "" {
		return st, model, nil
	}
	key, err := hex.DecodeString(keyHex)
	if err != nil || len(key) != 32 {
		return nil, nil, errors.New("GUARD_REPLY_KEY_HEX requires a 32-byte hex-encoded key")
	}
	st, err = st.WithGuardReplyKey(key)
	if err != nil {
		return nil, nil, err
	}
	model.EnabledForChat = true
	return st, model, nil
}

func loadLocalProvider() (*localProvider, error) {
	model := strings.TrimSpace(os.Getenv("LOCAL_PROVIDER_MODEL"))
	address := os.Getenv("LOCAL_PROVIDER_URL")
	if model == "" && address == "" {
		return nil, nil
	}
	if model == "" || len(model) > 256 || address == "" {
		return nil, errors.New("LOCAL_PROVIDER_MODEL and LOCAL_PROVIDER_URL must both be set")
	}
	client, err := provider.NewLocal(address)
	if err != nil {
		return nil, err
	}
	return &localProvider{client: client, model: model}, nil
}

func (p *localProvider) summarize(ctx context.Context, input string) (runtime.LocalCompletion, error) {
	result, err := p.client.Complete(ctx, provider.Request{
		Model: p.model,
		Messages: []provider.Message{
			{Role: "system", Content: "Extract the invoice total. Return only the currency code and amount separated by a space, for example USD 87. Copy the amount exactly; use no markdown, punctuation, or explanation."},
			{Role: "user", Content: input},
		},
		MaxTokens: 32,
	})
	if err != nil {
		return runtime.LocalCompletion{}, err
	}
	if result.FinishReason != "stop" {
		return runtime.LocalCompletion{}, errors.New("local invoice completion was truncated")
	}
	return runtime.LocalCompletion{Model: p.model, Summary: result.Content, Usage: (*runtime.TokenUsage)(result.Usage)}, nil
}

func checkLocalProvider(ctx context.Context, logger *slog.Logger) error {
	local, err := loadLocalProvider()
	if err != nil {
		return err
	}
	if local == nil {
		return errors.New("LOCAL_PROVIDER_MODEL and LOCAL_PROVIDER_URL are required")
	}
	defer local.client.Close()

	result, err := local.client.Complete(ctx, provider.Request{
		Model: local.model,
		Messages: []provider.Message{
			{Role: "user", Content: "Reply with the word ready."},
		},
		MaxTokens: 32,
	})
	if err != nil {
		return err
	}
	if strings.TrimSpace(result.Content) == "" {
		return errors.New("local model returned an empty completion")
	}
	logger.Info("local provider check passed", "finish_reason", result.FinishReason)
	return nil
}
