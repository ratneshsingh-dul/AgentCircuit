package api

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"net/http"
	"regexp"
	"time"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/store"
)

var digestPattern = regexp.MustCompile(`^[0-9a-f]{64}$`)

func (a *API) hasApprover(tenant string) bool {
	for _, principal := range a.approvers {
		if principal.TenantID == tenant {
			return true
		}
	}
	return false
}

func (a *API) resolveApproval(w http.ResponseWriter, r *http.Request) {
	principal := authenticate(r, a.approvers)
	if principal.TenantID == "" {
		writeError(w, http.StatusUnauthorized, "APPROVER_AUTH_REQUIRED")
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	sessionID, approvalID := r.PathValue("id"), r.PathValue("approval_id")
	if !ValidUUID(sessionID) || !ValidUUID(approvalID) {
		writeError(w, http.StatusBadRequest, "INVALID_APPROVAL_ID")
		return
	}
	var req store.ApprovalInput
	if !decode(w, r, &req) {
		return
	}
	if (req.Outcome != "APPROVE" && req.Outcome != "REJECT") ||
		!digestPattern.MatchString(req.ArgsHash) || !digestPattern.MatchString(req.PolicyHash) {
		writeError(w, http.StatusBadRequest, "INVALID_APPROVAL_REQUEST")
		return
	}
	actor := sha256.Sum256(append([]byte("agentcircuit-approver-v1"), principal.TokenDigest[:]...))
	ctx, cancel := context.WithTimeout(r.Context(), 8*time.Second)
	defer cancel()
	result, err := a.store.ResolveApproval(ctx, principal.TenantID, sessionID, approvalID, hex.EncodeToString(actor[:]), req)
	if err != nil {
		a.storeError(w, err)
		return
	}
	writeJSON(w, http.StatusOK, result)
}
