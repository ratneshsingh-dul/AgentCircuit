package api

import (
	"crypto/sha256"
	"encoding/hex"
	"net/http"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

func idempotencyKey(w http.ResponseWriter, r *http.Request) (string, bool) {
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY")
		return "", false
	}
	return keys[0], true
}

func (a *API) chatEnabled(w http.ResponseWriter) bool {
	if a.local == nil || a.local.Complete == nil {
		a.storeError(w, store.ErrLocalProviderDisabled)
		return false
	}
	if !a.local.EnabledForChat {
		a.storeError(w, store.ErrGuardStorageDisabled)
		return false
	}
	return true
}

func (a *API) chat(w http.ResponseWriter, r *http.Request, tenant string) {
	if !a.chatEnabled(w) {
		return
	}
	ids := r.Header.Values("X-Session-ID")
	if len(ids) != 1 || !ValidUUID(ids[0]) {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION_ID")
		return
	}
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var input struct {
		Model     string             `json:"model"`
		Messages  []provider.Message `json:"messages"`
		MaxTokens *int               `json:"max_tokens"`
		Stream    bool               `json:"stream"`
	}
	if !decode(w, r, &input) {
		return
	}
	if input.Stream {
		writeError(w, http.StatusBadRequest, "STREAMING_UNSUPPORTED")
		return
	}
	if input.Model != a.local.ID {
		a.storeError(w, store.ErrGuardModel)
		return
	}
	req := provider.Request{Model: input.Model, Messages: input.Messages, MaxTokens: 256}
	if input.MaxTokens != nil {
		req.MaxTokens = *input.MaxTokens
	}
	if err := req.Validate(); err != nil {
		writeError(w, http.StatusBadRequest, "INVALID_CHAT_REQUEST")
		return
	}
	result, err := a.store.GuardChat(r.Context(), tenant, ids[0], key, a.local.ID, req, a.local.Complete)
	if err != nil {
		a.storeError(w, err)
		return
	}
	digest := sha256.Sum256([]byte(tenant + "/" + ids[0] + "/" + key))
	writeJSON(w, http.StatusOK, map[string]any{
		"id": "chatcmpl-" + hex.EncodeToString(digest[:]), "object": "chat.completion", "created": result.Created,
		"model": req.Model, "usage": result.Usage,
		"choices": []map[string]any{{"index": 0, "finish_reason": result.FinishReason,
			"message": provider.Message{Role: "assistant", Content: result.Content}}},
	})
}
