package main

import (
	"context"
	"errors"
	"log/slog"
	"os"
	"strings"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
)

func checkLocalProvider(ctx context.Context, logger *slog.Logger) error {
	model := os.Getenv("LOCAL_PROVIDER_MODEL")
	if strings.TrimSpace(model) == "" {
		return errors.New("LOCAL_PROVIDER_MODEL is required")
	}
	local, err := provider.NewLocal(os.Getenv("LOCAL_PROVIDER_URL"))
	if err != nil {
		return err
	}
	defer local.Close()

	result, err := local.Complete(ctx, provider.Request{
		Model: model,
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
