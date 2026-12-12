package store

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var (
	ErrGuardMode     = errors.New("guard-only session required")
	ErrGuardBusy     = errors.New("guard request pending")
	ErrGuardUnknown  = errors.New("guard outcome unknown")
	ErrGuardModel    = errors.New("guard model does not match configuration")
	ErrGuardProvider = errors.New("local inference failed")
)

const guardRoute = "chat/completions"

func (s *Store) GuardChat(ctx context.Context, tenant, id, key, model string, req provider.Request, infer func(context.Context, provider.Request) (provider.Result, error)) (provider.Result, error) {
	if s.guardCipher == nil {
		return provider.Result{}, ErrGuardStorageDisabled
	}
	if infer == nil {
		return provider.Result{}, ErrLocalProviderDisabled
	}
	if req.Model != model {
		return provider.Result{}, ErrGuardModel
	}
	if err := req.Validate(); err != nil {
		return provider.Result{}, err
	}
	digest, err := runtime.Digest(req)
	if err != nil {
		return provider.Result{}, err
	}
	state, cached, err := s.beginGuard(ctx, tenant, id, key, model, digest)
	if err != nil {
		return provider.Result{}, err
	}
	if cached != nil {
		return *cached, nil
	}
	result, inferenceErr := infer(ctx, req)
	result.Created = time.Now().Unix()
	// Record the outcome even when the HTTP client has disconnected.
	recordCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	if err := s.finishGuard(recordCtx, tenant, id, key, *state, result, inferenceErr); err != nil {
		return provider.Result{}, err
	}
	if inferenceErr != nil {
		return provider.Result{}, ErrGuardProvider
	}
	return result, nil
}

func (s *Store) beginGuard(ctx context.Context, tenant, id, key, model, digest string) (*runtime.State, *provider.Result, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return nil, nil, err
	}
	defer tx.Rollback(context.Background())
	p, err := lockPosition(ctx, tx, tenant, id)
	if err != nil {
		return nil, nil, err
	}
	if p.session.Mode != "GUARD_ONLY" {
		return nil, nil, ErrGuardMode
	}
	var storedHash, status string
	var cached json.RawMessage
	err = tx.QueryRow(ctx, `SELECT request_hash,status,response FROM idempotency_keys
		WHERE tenant_id=$1 AND session_id=$2 AND route=$3 AND key=$4`, tenant, id, guardRoute, key).Scan(&storedHash, &status, &cached)
	if err == nil {
		if storedHash != digest {
			return nil, nil, ErrConflict
		}
		if status == "COMPLETED" {
			result, err := s.openGuardReply(tenant, id, key, digest, cached)
			return nil, &result, err
		}
		if status == "UNKNOWN" {
			return nil, nil, ErrGuardUnknown
		}
	} else if !errors.Is(err, pgx.ErrNoRows) {
		return nil, nil, err
	}
	switch p.session.Status {
	case "PAUSED_UNKNOWN":
		return nil, nil, ErrGuardUnknown
	case "RUNNING":
		var active bool
		err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM jobs WHERE tenant_id=$1 AND session_id=$2
			AND step_index=$3 AND status='RUNNING' AND lease_until>clock_timestamp())`, tenant, id, p.session.NextStep).Scan(&active)
		if err != nil {
			return nil, nil, err
		}
		if active {
			return nil, nil, ErrGuardBusy
		}
		return nil, nil, ErrGuardUnknown
	case "READY":
		if status != "" {
			return nil, nil, ErrGuardUnknown
		}
	default:
		return nil, nil, ErrGuardMode
	}
	if p.seq >= maxReplayEvents {
		return nil, nil, ErrReplayUnavailable
	}
	state, err := checkedState(ctx, tx, tenant, p, p.session.NextStep-1)
	if err != nil {
		return nil, nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO jobs(tenant_id,id,session_id,step_index,status,lease_until,fence)
		VALUES($1,gen_random_uuid(),$2,$3,'RUNNING',clock_timestamp()+interval '120 seconds',1)`, tenant, id, p.session.NextStep); err != nil {
		return nil, nil, err
	}
	if _, err = tx.Exec(ctx, `INSERT INTO idempotency_keys(tenant_id,session_id,route,key,request_hash,status,expires_at)
		VALUES($1,$2,$3,$4,$5,'PENDING',clock_timestamp()+interval '7 days')`, tenant, id, guardRoute, key, digest); err != nil {
		return nil, nil, err
	}
	intent := runtime.Transition{Kind: runtime.ModelRequested, Payload: runtime.GuardRequest{Model: model, RequestHash: digest}}
	if err := appendFixture(ctx, tx, tenant, p, &state, state.NextStep, []runtime.Transition{intent}); err != nil {
		return nil, nil, err
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, nil, err
	}
	return &state, nil, nil
}

func (s *Store) finishGuard(ctx context.Context, tenant, id, key string, state runtime.State, result provider.Result, inferenceErr error) error {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return err
	}
	defer tx.Rollback(context.Background())
	p, err := lockPosition(ctx, tx, tenant, id)
	if err != nil {
		return err
	}
	hash, err := runtime.Digest(state)
	if err != nil {
		return err
	}
	if p.stateHash != hash || p.session.Status != "RUNNING" || p.session.NextStep != state.NextStep {
		return ErrGuardUnknown
	}
	intent := state.GuardPending
	status, jobStatus := "UNKNOWN", "PAUSED"
	event := runtime.Transition{Kind: runtime.RunPaused, Payload: runtime.GuardUnknown{
		Status: "PAUSED_UNKNOWN", Reason: "MODEL_OUTCOME_UNKNOWN", RequestHash: intent.RequestHash,
	}}
	var response json.RawMessage
	if inferenceErr == nil {
		response, err = s.sealGuardReply(tenant, id, key, intent.RequestHash, result)
		if err != nil {
			return err
		}
		contentHash, err := runtime.Digest(result.Content)
		if err != nil {
			return err
		}
		event = runtime.Transition{Kind: runtime.ModelCompleted, Payload: runtime.GuardCompletion{
			Model: intent.Model, RequestHash: intent.RequestHash, ContentHash: contentHash, FinishReason: result.FinishReason,
			Usage: (*runtime.TokenUsage)(result.Usage),
		}}
		status, jobStatus = "COMPLETED", "COMPLETED"
	}
	tag, err := tx.Exec(ctx, `UPDATE jobs SET status=$4,lease_until=NULL WHERE tenant_id=$1 AND session_id=$2
		AND step_index=$3 AND status='RUNNING' AND fence=1 AND lease_until>clock_timestamp()`, tenant, id, state.NextStep, jobStatus)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrGuardUnknown
	}
	tag, err = tx.Exec(ctx, `UPDATE idempotency_keys SET status=$5,response=$6 WHERE tenant_id=$1
		AND session_id=$2 AND route=$3 AND key=$4 AND status='PENDING' AND request_hash=$7`, tenant, id, guardRoute, key, status, response, intent.RequestHash)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrGuardUnknown
	}
	if err := appendFixture(ctx, tx, tenant, p, &state, state.NextStep, []runtime.Transition{event}); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
