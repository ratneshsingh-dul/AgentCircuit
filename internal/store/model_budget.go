package store

import (
	"context"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var errModelBudgetState = errors.New("model reservation does not match the active job")

func reserveModelBudget(ctx context.Context, tx pgx.Tx, tenant, id string, budget runtime.ModelBudget) error {
	tag, err := tx.Exec(ctx, `INSERT INTO budget_reservations
		(tenant_id,id,session_id,step_index,attempt_no,reserved_micros,status,deadline)
		SELECT tenant_id,gen_random_uuid(),session_id,step_index,fence,$5,'OPEN',
		       COALESCE(lease_until,clock_timestamp())
		FROM jobs WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3 AND fence=$4`,
		tenant, id, budget.Step, budget.Attempt, budget.Micros)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errModelBudgetState
	}
	return nil
}

func closeModelBudget(ctx context.Context, tx pgx.Tx, tenant, id string, budget runtime.ModelBudget, event string) error {
	status, source, settled := "RELEASED", "NONE", int64(0)
	switch event {
	case runtime.BudgetSettled:
		status = "SETTLED"
		settled = budget.Micros
		if settled > 0 {
			source = "CEILING"
		}
	case runtime.BudgetReleased:
	default:
		return errModelBudgetState
	}
	tag, err := tx.Exec(ctx, `UPDATE budget_reservations
		SET status=$6,settled_micros=$7,usage_source=$8
		WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3 AND attempt_no=$4
		  AND reserved_micros=$5 AND status='OPEN'`,
		tenant, id, budget.Step, budget.Attempt, budget.Micros, status, settled, source)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return errModelBudgetState
	}
	return nil
}
