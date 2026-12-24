package store

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

// TickApproval opens a single local mock-email approval under the session lock.
func (s *Store) TickApproval(ctx context.Context, tenant string) error {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	p, err := nextInvoice(ctx, tx, tenant, runtime.ApprovalWorkflow)
	if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, ErrNotFound) {
		return nil
	}
	if err != nil {
		return err
	}
	state, err := checkedState(ctx, tx, tenant, p, p.session.NextStep-1)
	if err != nil {
		return err
	}

	var id string
	var expires time.Time
	err = tx.QueryRow(ctx, `SELECT gen_random_uuid()::text, clock_timestamp() + interval '15 minutes'`).Scan(&id, &expires)
	if err != nil {
		return err
	}
	transitions, request, err := runtime.MockEmailProposal(state, id, expires)
	if err != nil {
		return err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO approvals
		(tenant_id,id,session_id,step_index,args_hash,policy_hash,status,expires_at)
		VALUES($1,$2,$3,$4,$5,$6,'PENDING',$7)`,
		tenant, request.ID, p.session.ID, p.session.NextStep, request.ArgsHash, request.PolicyHash, request.ExpiresAt); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE jobs SET status='PAUSED' WHERE tenant_id=$1 AND session_id=$2
		AND step_index=$3 AND status='READY'`, tenant, p.session.ID, p.session.NextStep)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrUnsupportedRun
	}
	if err := appendFixture(ctx, tx, tenant, p, &state, p.session.NextStep, transitions); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
