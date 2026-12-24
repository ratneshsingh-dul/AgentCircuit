package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/broker"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var ErrApprovalConflict = errors.New("approval no longer matches the requested action")

type ApprovalInput struct {
	Outcome    string `json:"outcome"`
	ArgsHash   string `json:"args_hash"`
	PolicyHash string `json:"policy_hash"`
}

type ApprovalResult struct {
	ID         string     `json:"approval_id"`
	Status     string     `json:"status"`
	ResolvedAt *time.Time `json:"resolved_at"`
}

func (s *Store) ResolveApproval(ctx context.Context, tenant, sessionID, approvalID, actor string, input ApprovalInput) (ApprovalResult, error) {
	if actor == "" || (input.Outcome != "APPROVE" && input.Outcome != "REJECT") {
		return ApprovalResult{}, ErrApprovalConflict
	}
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return ApprovalResult{}, err
	}
	defer tx.Rollback(context.Background())
	p, err := lockPosition(ctx, tx, tenant, sessionID)
	if err != nil {
		return ApprovalResult{}, err
	}
	result := ApprovalResult{ID: approvalID}
	var argsHash, policyHash string
	var storedActor *string
	var expires time.Time
	var step int
	err = tx.QueryRow(ctx, `SELECT status,args_hash,policy_hash,actor_id,resolved_at,expires_at,step_index
		FROM approvals WHERE tenant_id=$1 AND session_id=$2 AND id=$3`, tenant, sessionID, approvalID).
		Scan(&result.Status, &argsHash, &policyHash, &storedActor, &result.ResolvedAt, &expires, &step)
	if errors.Is(err, pgx.ErrNoRows) {
		return ApprovalResult{}, ErrNotFound
	}
	if err != nil {
		return ApprovalResult{}, err
	}
	if input.ArgsHash != argsHash || input.PolicyHash != policyHash {
		return ApprovalResult{}, ErrApprovalConflict
	}
	if result.Status != "PENDING" {
		sameOutcome := result.Status == "EXPIRED" || result.Status == "CONSUMED" && input.Outcome == "APPROVE" ||
			result.Status == "REJECTED" && input.Outcome == "REJECT"
		if storedActor == nil || *storedActor != actor || !sameOutcome {
			return ApprovalResult{}, ErrApprovalConflict
		}
		if result.ResolvedAt != nil {
			timestamp := result.ResolvedAt.UTC()
			result.ResolvedAt = &timestamp
		}
		return result, tx.Commit(ctx)
	}

	state, _, err := verifiedHistory(ctx, tx, tenant, p)
	if err != nil {
		return ApprovalResult{}, err
	}
	request := state.PendingApproval
	if request == nil || request.ID != approvalID || state.Workflow != runtime.ApprovalWorkflow ||
		p.session.Status != "PAUSED_APPROVAL" || p.session.NextStep != step ||
		request.ArgsHash != argsHash || request.PolicyHash != policyHash || !request.ExpiresAt.Equal(expires) {
		return ApprovalResult{}, ErrApprovalConflict
	}
	var now time.Time
	if err := tx.QueryRow(ctx, `SELECT clock_timestamp()`).Scan(&now); err != nil {
		return ApprovalResult{}, err
	}
	now = now.UTC()
	outcome, jobStatus := "REJECTED", "FAILED"
	if !now.Before(expires) {
		outcome = "EXPIRED"
	} else if input.Outcome == "APPROVE" {
		outcome, jobStatus = "APPROVED", "COMPLETED"
	}
	resolution := runtime.ApprovalResolution{ID: approvalID, DecisionHash: request.DecisionHash,
		Outcome: outcome, Actor: actor, ResolvedAt: now}
	if err := appendFixture(ctx, tx, tenant, p, &state, step, runtime.MockEmailResolution(resolution)); err != nil {
		return ApprovalResult{}, err
	}
	result.Status = outcome
	if outcome == "APPROVED" {
		// The synthetic email's only effect is this local receipt. It commits
		// with the approval and events, so a retry cannot repeat the write.
		if _, err := tx.Exec(ctx, `INSERT INTO effects(tenant_id,id,session_id,op_key,args_hash,status,result)
			VALUES($1,gen_random_uuid(),$2,$3,$4,'SUCCEEDED',jsonb_build_object('outcome',$5::text))`,
			tenant, sessionID, "mock-email:"+approvalID, argsHash, broker.MockEmailRecorded); err != nil {
			return ApprovalResult{}, err
		}
		result.Status = "CONSUMED"
	}
	tag, err := tx.Exec(ctx, `UPDATE jobs SET status=$4,fence=fence+1 WHERE tenant_id=$1 AND session_id=$2
		AND step_index=$3 AND status='PAUSED'`, tenant, sessionID, step, jobStatus)
	if err != nil {
		return ApprovalResult{}, err
	}
	if tag.RowsAffected() != 1 {
		return ApprovalResult{}, ErrApprovalConflict
	}
	tag, err = tx.Exec(ctx, `UPDATE approvals SET status=$4,actor_id=$5,resolved_at=$6
		WHERE tenant_id=$1 AND session_id=$2 AND id=$3 AND status='PENDING'`,
		tenant, sessionID, approvalID, result.Status, actor, now)
	if err != nil {
		return ApprovalResult{}, err
	}
	if tag.RowsAffected() != 1 {
		return ApprovalResult{}, ErrApprovalConflict
	}
	result.ResolvedAt = &now
	return result, tx.Commit(ctx)
}
