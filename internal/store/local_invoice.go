package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var ErrLocalProviderDisabled = errors.New("local model provider is not configured")

type localInvoiceClaim struct {
	position position
	state    runtime.State
	input    string
	fence    int64
}

// TickLocalInvoice performs a policy-checked fixture read or one leased local
// inference. The inference runs after the claim commits and holds no SQL lock.
func (s *Store) TickLocalInvoice(ctx context.Context, tenant string, infer func(context.Context, string) (runtime.LocalCompletion, error)) error {
	claim, err := s.claimLocalInvoice(ctx, tenant)
	if err != nil || claim == nil {
		return err
	}
	completion, err := infer(ctx, claim.input)
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if err != nil {
		return s.finishLocalInvoice(ctx, tenant, *claim, runtime.LocalInvoiceUnavailable())
	}
	return s.finishLocalInvoice(ctx, tenant, *claim, runtime.LocalInvoiceFinished(claim.state, completion))
}

func (s *Store) claimLocalInvoice(ctx context.Context, tenant string) (*localInvoiceClaim, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback(context.Background())
	p, err := nextInvoice(ctx, tx, tenant, runtime.LocalInvoiceWorkflow)
	if errors.Is(err, ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	state, err := checkedState(ctx, tx, tenant, p, p.session.NextStep-1)
	if err != nil {
		return nil, err
	}
	if state.NextStep == 1 {
		transitions, err := runtime.LocalInvoiceRead(state)
		if err != nil {
			return nil, err
		}
		if err := finishReadyInvoice(ctx, tx, tenant, p, state, transitions); err != nil {
			return nil, err
		}
		return nil, tx.Commit(ctx)
	}
	input, err := runtime.LocalInvoiceInput(state)
	if err != nil {
		return nil, err
	}
	claim := &localInvoiceClaim{position: p, state: state, input: input}
	err = tx.QueryRow(ctx, `UPDATE jobs SET status='RUNNING', fence=fence+1,
		lease_until=clock_timestamp() + interval '120 seconds'
		WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3
		  AND (status='READY' OR (status='RUNNING' AND lease_until<=clock_timestamp()))
		RETURNING fence`, tenant, p.session.ID, p.session.NextStep).Scan(&claim.fence)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return claim, tx.Commit(ctx)
}

func (s *Store) finishLocalInvoice(ctx context.Context, tenant string, claim localInvoiceClaim, transitions []runtime.Transition) error {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	p, err := lockPosition(ctx, tx, tenant, claim.position.session.ID)
	if err != nil {
		return err
	}
	if p.seq != claim.position.seq || p.hash != claim.position.hash || p.session.NextStep != claim.position.session.NextStep {
		return nil
	}
	state := claim.state
	if err := appendFixture(ctx, tx, tenant, p, &state, p.session.NextStep, transitions); err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE jobs SET status=$5, lease_until=NULL
		WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3
		  AND fence=$4 AND status='RUNNING' AND lease_until>clock_timestamp()`,
		tenant, p.session.ID, p.session.NextStep, claim.fence, state.Status)
	if err != nil {
		return err
	}
	if tag.RowsAffected() == 0 {
		return nil // The transaction rolls back any result from a stale worker.
	}
	return tx.Commit(ctx)
}
