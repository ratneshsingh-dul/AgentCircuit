package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

var (
	uuidPattern          = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	keyPattern           = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
	guardPolicyDigest    = sha256.Sum256([]byte("guard-chat-local-text-v1"))
	approvalPolicyDigest = sha256.Sum256([]byte(broker.MockEmailPolicyVersion))
)

func ValidUUID(s string) bool { return uuidPattern.MatchString(s) }

type Principal struct {
	TenantID    string
	TokenDigest [sha256.Size]byte
}

type LocalModel struct {
	ID             string
	EnabledForChat bool
	Complete       func(context.Context, provider.Request) (provider.Result, error)
}

type sessionStore interface {
	Ready(context.Context) error
	Create(context.Context, string, string, string, store.CreateSession) (store.Session, error)
	Trace(context.Context, string, string, int64, int) (store.Trace, error)
	ReplayRecorded(context.Context, string, string) (store.RecordedReplay, error)
	EnqueueInvoice(context.Context, string, string, bool) (store.Session, error)
	ForkFixture(context.Context, string, string, int, string) (store.Session, error)
	GuardChat(context.Context, string, string, string, string, provider.Request, func(context.Context, provider.Request) (provider.Result, error)) (provider.Result, error)
	ResolveApproval(context.Context, string, string, string, string, store.ApprovalInput) (store.ApprovalResult, error)
}

type API struct {
	store      sessionStore
	principals []Principal
	approvers  []Principal
	policyHash string
	local      *LocalModel
	logger     *slog.Logger
}

func New(st sessionStore, principals []Principal, policyHash string, local *LocalModel, logger *slog.Logger, approvers ...Principal) http.Handler {
	a := &API{store: st, principals: principals, approvers: approvers, policyHash: policyHash, local: local, logger: logger}
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	router.HandleFunc("GET /readyz", a.ready)
	const sessionTimeout = 8 * time.Second
	router.HandleFunc("POST /v1/sessions", a.authenticated(sessionTimeout, a.create))
	router.HandleFunc("GET /v1/sessions/{id}/trace", a.authenticated(sessionTimeout, a.trace))
	router.HandleFunc("POST /v1/sessions/{id}/replay", a.authenticated(sessionTimeout, a.replay))
	router.HandleFunc("POST /v1/sessions/{id}/run", a.authenticated(sessionTimeout, a.run))
	router.HandleFunc("POST /v1/sessions/{id}/approvals/{approval_id}/resolve", a.resolveApproval)
	router.HandleFunc("POST /v1/chat/completions", a.authenticated(100*time.Second, a.chat))
	return router
}

func (a *API) authenticated(timeout time.Duration, next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		principal := authenticate(r, a.principals)
		if principal.TenantID == "" {
			writeError(w, http.StatusUnauthorized, "AUTH_REQUIRED")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), timeout)
		defer cancel()
		next(w, r.WithContext(ctx), principal.TenantID)
	}
}

func authenticate(r *http.Request, principals []Principal) Principal {
	tokens := r.Header.Values("Authorization")
	if len(tokens) != 1 {
		return Principal{}
	}
	scheme, token, ok := strings.Cut(tokens[0], " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") || len(token) < 32 || len(token) > 512 {
		return Principal{}
	}
	digest := sha256.Sum256([]byte(token))
	var match Principal
	for _, principal := range principals {
		if subtle.ConstantTimeCompare(digest[:], principal.TokenDigest[:]) == 1 {
			match = principal
		}
	}
	return match
}

func (a *API) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()
	if err := a.store.Ready(ctx); err != nil {
		writeError(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready"})
}

func (a *API) create(w http.ResponseWriter, r *http.Request, tenant string) {
	key, ok := idempotencyKey(w, r)
	if !ok {
		return
	}
	var req store.CreateSession
	if !decode(w, r, &req) {
		return
	}
	validMode := req.Mode == "MANAGED" || req.Mode == "GUARD_ONLY"
	validWorkflow := req.Workflow == runtime.InvoiceWorkflow ||
		(req.Workflow == runtime.LocalInvoiceWorkflow && req.Mode == "MANAGED") ||
		(req.Workflow == runtime.ApprovalWorkflow && req.Mode == "MANAGED") ||
		(req.Workflow == runtime.GuardChatWorkflow && req.Mode == "GUARD_ONLY")
	if !validMode || !validWorkflow || req.BudgetMicros < 0 {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION")
		return
	}
	if req.Workflow == runtime.LocalInvoiceWorkflow && a.local == nil {
		a.storeError(w, store.ErrLocalProviderDisabled)
		return
	}
	if req.Workflow == runtime.GuardChatWorkflow && !a.chatEnabled(w) {
		return
	}
	if req.Workflow == runtime.ApprovalWorkflow && !a.hasApprover(tenant) {
		writeError(w, http.StatusServiceUnavailable, "APPROVER_UNAVAILABLE")
		return
	}
	policy := a.policyHash
	if req.Mode == "GUARD_ONLY" {
		policy = hex.EncodeToString(guardPolicyDigest[:])
	} else if req.Workflow == runtime.ApprovalWorkflow {
		policy = hex.EncodeToString(approvalPolicyDigest[:])
	}
	result, err := a.store.Create(r.Context(), tenant, key, policy, req)
	if err != nil {
		a.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusCreated, result)
}

func (a *API) trace(w http.ResponseWriter, r *http.Request, tenant string) {
	id := r.PathValue("id")
	cursor, limit := int64(0), 50
	query := r.URL.Query()
	if raw := query.Get("cursor"); raw != "" {
		value, err := strconv.ParseInt(raw, 10, 64)
		if err != nil || value < 0 {
			writeError(w, http.StatusBadRequest, "INVALID_CURSOR")
			return
		}
		cursor = value
	}
	if raw := query.Get("limit"); raw != "" {
		value, err := strconv.Atoi(raw)
		if err != nil || value < 1 || value > 100 {
			writeError(w, http.StatusBadRequest, "INVALID_LIMIT")
			return
		}
		limit = value
	}
	if !ValidUUID(id) {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION_ID")
		return
	}
	result, err := a.store.Trace(r.Context(), tenant, id, cursor, limit)
	if err != nil {
		a.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func (a *API) run(w http.ResponseWriter, r *http.Request, tenant string) {
	id := r.PathValue("id")
	if !ValidUUID(id) {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION_ID")
		return
	}
	s, err := a.store.EnqueueInvoice(r.Context(), tenant, id, a.local != nil)
	if err != nil {
		a.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusAccepted, s)
}

func (a *API) replay(w http.ResponseWriter, r *http.Request, tenant string) {
	id := r.PathValue("id")
	if !ValidUUID(id) {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION_ID")
		return
	}
	var req struct {
		Mode        string `json:"mode"`
		ForkStep    int    `json:"fork_step"`
		PromptPatch string `json:"prompt_patch"`
	}
	if !decode(w, r, &req) {
		return
	}
	if req.Mode == "branch" {
		result, err := a.store.ForkFixture(r.Context(), tenant, id, req.ForkStep, req.PromptPatch)
		if err != nil {
			a.storeError(w, err)
			return
		}
		writeJSON(w, http.StatusCreated, result)
		return
	}
	if req.Mode != "recorded" || req.ForkStep != 0 || req.PromptPatch != "" {
		writeError(w, http.StatusBadRequest, "UNSUPPORTED_REPLAY_MODE")
		return
	}
	result, err := a.store.ReplayRecorded(r.Context(), tenant, id)
	if err != nil {
		a.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}

func decode(w http.ResponseWriter, r *http.Request, out any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, 64*1024)
	decoder := json.NewDecoder(r.Body)
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(out); err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, "BODY_TOO_LARGE")
		} else {
			writeError(w, http.StatusBadRequest, "INVALID_JSON")
		}
		return false
	}
	var trailing any
	if err := decoder.Decode(&trailing); !errors.Is(err, io.EOF) {
		writeError(w, http.StatusBadRequest, "INVALID_JSON")
		return false
	}
	return true
}

func (a *API) storeError(w http.ResponseWriter, err error) {
	switch {
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "SESSION_NOT_FOUND")
	case errors.Is(err, store.ErrConflict):
		writeError(w, http.StatusConflict, "IDEMPOTENCY_MISMATCH")
	case errors.Is(err, store.ErrApprovalConflict):
		writeError(w, http.StatusConflict, "APPROVAL_CONFLICT")
	case errors.Is(err, store.ErrLocalProviderDisabled):
		writeError(w, http.StatusServiceUnavailable, "LOCAL_PROVIDER_DISABLED")
	case errors.Is(err, store.ErrGuardStorageDisabled):
		writeError(w, http.StatusServiceUnavailable, "GUARD_STORAGE_DISABLED")
	case errors.Is(err, store.ErrGuardMode):
		writeError(w, http.StatusConflict, "GUARD_ONLY_REQUIRED")
	case errors.Is(err, store.ErrGuardBusy):
		writeError(w, http.StatusConflict, "GUARD_REQUEST_PENDING")
	case errors.Is(err, store.ErrGuardUnknown):
		writeError(w, http.StatusConflict, "GUARD_OUTCOME_UNKNOWN")
	case errors.Is(err, store.ErrGuardModel):
		writeError(w, http.StatusBadRequest, "MODEL_NOT_ALLOWED")
	case errors.Is(err, store.ErrGuardProvider):
		writeError(w, http.StatusBadGateway, "LOCAL_PROVIDER_FAILED")
	case errors.Is(err, store.ErrInvalidFork), errors.Is(err, store.ErrUnsupportedRun):
		writeError(w, http.StatusConflict, "FIXTURE_ACTION_UNAVAILABLE")
	case errors.Is(err, store.ErrReplayUnavailable):
		writeError(w, http.StatusConflict, "REPLAY_UNAVAILABLE")
	default:
		a.logger.Error("runtime storage operation failed", "error_type", errorType(err))
		writeError(w, http.StatusServiceUnavailable, "DEPENDENCY_UNAVAILABLE")
	}
}

func errorType(err error) string {
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline"
	}
	return "storage"
}

func writeError(w http.ResponseWriter, status int, code string) {
	writeJSON(w, status, map[string]string{"error": code})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}
