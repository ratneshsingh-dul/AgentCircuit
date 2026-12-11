package api

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

var (
	uuidPattern = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)
	keyPattern  = regexp.MustCompile(`^[A-Za-z0-9._:-]{1,128}$`)
)

func ValidUUID(s string) bool { return uuidPattern.MatchString(s) }

type Principal struct {
	TenantID    string
	TokenDigest [sha256.Size]byte
}

type sessionStore interface {
	Ready(context.Context) error
	Create(context.Context, string, string, string, store.CreateSession) (store.Session, error)
	Trace(context.Context, string, string, int64, int) (store.Trace, error)
	ReplayRecorded(context.Context, string, string) (store.RecordedReplay, error)
	EnqueueInvoice(context.Context, string, string, bool) (store.Session, error)
	ForkFixture(context.Context, string, string, int, string) (store.Session, error)
}

type API struct {
	store        sessionStore
	principals   []Principal
	policyHash   string
	localEnabled bool
	logger       *slog.Logger
}

func New(st sessionStore, principals []Principal, policyHash string, localEnabled bool, logger *slog.Logger) http.Handler {
	a := &API{store: st, principals: principals, policyHash: policyHash, localEnabled: localEnabled, logger: logger}
	router := http.NewServeMux()
	router.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	router.HandleFunc("GET /readyz", a.ready)
	router.HandleFunc("POST /v1/sessions", a.authenticated(a.create))
	router.HandleFunc("GET /v1/sessions/{id}/trace", a.authenticated(a.trace))
	router.HandleFunc("POST /v1/sessions/{id}/replay", a.authenticated(a.replay))
	router.HandleFunc("POST /v1/sessions/{id}/run", a.authenticated(a.run))
	return router
}

func (a *API) authenticated(next func(http.ResponseWriter, *http.Request, string)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		tokens := r.Header.Values("Authorization")
		var token string
		if len(tokens) == 1 {
			token, _ = strings.CutPrefix(tokens[0], "Bearer ")
		}
		if len(token) < 32 || len(token) > 512 {
			writeError(w, http.StatusUnauthorized, "AUTH_REQUIRED")
			return
		}
		digest := sha256.Sum256([]byte(token))
		var tenant string
		for _, principal := range a.principals {
			if subtle.ConstantTimeCompare(digest[:], principal.TokenDigest[:]) == 1 {
				tenant = principal.TenantID
			}
		}
		if tenant == "" {
			writeError(w, http.StatusUnauthorized, "AUTH_REQUIRED")
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
		defer cancel()
		next(w, r.WithContext(ctx), tenant)
	}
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
	keys := r.Header.Values("Idempotency-Key")
	if len(keys) != 1 || !keyPattern.MatchString(keys[0]) {
		writeError(w, http.StatusBadRequest, "INVALID_IDEMPOTENCY_KEY")
		return
	}
	var req store.CreateSession
	if !decode(w, r, &req) {
		return
	}
	if (req.Mode != "MANAGED" && req.Mode != "GUARD_ONLY") || req.BudgetMicros < 0 ||
		(req.Workflow != runtime.InvoiceWorkflow && req.Workflow != runtime.LocalInvoiceWorkflow) ||
		(req.Workflow == runtime.LocalInvoiceWorkflow && req.Mode != "MANAGED") {
		writeError(w, http.StatusBadRequest, "INVALID_SESSION")
		return
	}
	if req.Workflow == runtime.LocalInvoiceWorkflow && !a.localEnabled {
		a.storeError(w, store.ErrLocalProviderDisabled)
		return
	}
	result, err := a.store.Create(r.Context(), tenant, keys[0], a.policyHash, req)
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
	s, err := a.store.EnqueueInvoice(r.Context(), tenant, id, a.localEnabled)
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
	case errors.Is(err, store.ErrLocalProviderDisabled):
		writeError(w, http.StatusServiceUnavailable, "LOCAL_PROVIDER_DISABLED")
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
