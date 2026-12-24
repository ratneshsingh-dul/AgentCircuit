package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var ErrUnsupportedRun = errors.New("managed fixture is unavailable for this session")
var ErrInvalidFork = errors.New("requested fixture fork is unavailable")

type position struct {
	session   Session
	workflow  string
	seq       int64
	hash      string
	stateHash string
}

func lockPosition(ctx context.Context, tx pgx.Tx, tenant, id string) (position, error) {
	var p position
	err := tx.QueryRow(ctx, `SELECT id::text, mode, status, next_step, parent_id::text,
		fork_step, workflow_version, next_seq, last_event_hash, state_hash FROM sessions
		WHERE tenant_id=$1 AND id=$2 FOR UPDATE`, tenant, id).Scan(
		&p.session.ID, &p.session.Mode, &p.session.Status, &p.session.NextStep,
		&p.session.ParentID, &p.session.ForkStep, &p.workflow, &p.seq, &p.hash, &p.stateHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return position{}, ErrNotFound
	}
	return p, err
}

func (s *Store) EnqueueFixture(ctx context.Context, tenant, id string) (Session, error) {
	return s.EnqueueInvoice(ctx, tenant, id, false)
}

func (s *Store) EnqueueInvoice(ctx context.Context, tenant, id string, localEnabled bool) (Session, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback(context.Background())
	p, err := lockPosition(ctx, tx, tenant, id)
	if err != nil {
		return Session{}, err
	}
	if p.session.Mode != "MANAGED" {
		return Session{}, ErrUnsupportedRun
	}
	if p.workflow == runtime.LocalInvoiceWorkflow && !localEnabled {
		return Session{}, ErrLocalProviderDisabled
	}
	if p.session.Status == "READY" || p.session.Status == "RUNNING" {
		if err := queueFixtureStep(ctx, tx, tenant, id, p.session.NextStep); err != nil {
			return Session{}, err
		}
	}
	return p.session, tx.Commit(ctx)
}

func queueFixtureStep(ctx context.Context, tx pgx.Tx, tenant, id string, step int) error {
	_, err := tx.Exec(ctx, `INSERT INTO jobs(tenant_id,id,session_id,step_index,status)
		VALUES ($1,gen_random_uuid(),$2,$3,'READY')
		ON CONFLICT (tenant_id,session_id,step_index) DO NOTHING`, tenant, id, step)
	return err
}

// TickFixture performs one pure scripted transition under a session row lock.
// Since it makes no external call, recovery is PostgreSQL rollback and retry.
func (s *Store) TickFixture(ctx context.Context, tenant string) (bool, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return false, err
	}
	defer tx.Rollback(context.Background())
	p, err := nextInvoice(ctx, tx, tenant, runtime.InvoiceWorkflow)
	if errors.Is(err, ErrNotFound) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	state, err := checkedState(ctx, tx, tenant, p, p.session.NextStep-1)
	if err != nil {
		return false, err
	}
	transitions, err := runtime.NextInvoice(state)
	if err != nil {
		return false, err
	}
	if err := finishReadyInvoice(ctx, tx, tenant, p, state, transitions); err != nil {
		return false, err
	}
	return true, tx.Commit(ctx)
}

func nextInvoice(ctx context.Context, tx pgx.Tx, tenant, workflow string) (position, error) {
	var id string
	err := tx.QueryRow(ctx, `SELECT s.id::text FROM sessions s JOIN jobs j
		ON j.tenant_id=s.tenant_id AND j.session_id=s.id AND j.step_index=s.next_step
		WHERE s.tenant_id=$1 AND s.workflow_version=$2 AND s.mode='MANAGED'
		  AND s.status IN ('READY','RUNNING')
		  AND (j.status='READY' OR ($2=$3 AND j.status='RUNNING' AND j.lease_until<=clock_timestamp()))
		ORDER BY s.created_at, s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED`, tenant, workflow, runtime.LocalInvoiceWorkflow).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return position{}, ErrNotFound
	}
	if err != nil {
		return position{}, err
	}
	return lockPosition(ctx, tx, tenant, id)
}

func finishReadyInvoice(ctx context.Context, tx pgx.Tx, tenant string, p position, state runtime.State, transitions []runtime.Transition) error {
	status := "COMPLETED"
	if transitions[0].Kind == runtime.RunPaused {
		status = "PAUSED"
	}
	var attempt int64
	err := tx.QueryRow(ctx, `UPDATE jobs SET status=$4,fence=fence+1
		WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3 AND status='READY'
		RETURNING fence`, tenant, p.session.ID, p.session.NextStep, status).Scan(&attempt)
	if errors.Is(err, pgx.ErrNoRows) {
		return ErrUnsupportedRun
	}
	if err != nil {
		return err
	}
	if p.workflow == runtime.InvoiceWorkflow && transitions[0].Kind == runtime.ModelCompleted {
		budget := runtime.ModelBudget{Step: p.session.NextStep, Attempt: attempt, Micros: runtime.FixtureModelCharge}
		if err := reserveModelBudget(ctx, tx, tenant, p.session.ID, budget); err != nil {
			return err
		}
		if err := closeModelBudget(ctx, tx, tenant, p.session.ID, budget, runtime.BudgetSettled); err != nil {
			return err
		}
		transitions = []runtime.Transition{
			{Kind: runtime.BudgetReserved, Payload: budget},
			transitions[0],
			{Kind: runtime.BudgetSettled, Payload: budget},
		}
	}
	if err := appendFixture(ctx, tx, tenant, p, &state, p.session.NextStep, transitions); err != nil {
		return err
	}
	if state.Status == "RUNNING" {
		return queueFixtureStep(ctx, tx, tenant, p.session.ID, state.NextStep)
	}
	return nil
}

// checkedState verifies both the active hash chain and the requested boundary.
func checkedState(ctx context.Context, tx pgx.Tx, tenant string, p position, throughStep int) (runtime.State, error) {
	var seq int64
	var checkpointHash string
	err := tx.QueryRow(ctx, `SELECT through_seq,state_hash FROM checkpoints
		WHERE tenant_id=$1 AND session_id=$2 AND step_index=$3`, tenant, p.session.ID, throughStep).
		Scan(&seq, &checkpointHash)
	if errors.Is(err, pgx.ErrNoRows) {
		return runtime.State{}, ErrReplayUnavailable
	}
	if err != nil {
		return runtime.State{}, err
	}
	state, events, err := verifiedHistory(ctx, tx, tenant, p)
	if err != nil {
		return runtime.State{}, err
	}
	if seq < 1 || seq > int64(len(events)) {
		return runtime.State{}, ErrReplayUnavailable
	}
	if seq != int64(len(events)) {
		state, err = runtime.Reduce(events[:seq])
		if err != nil {
			return runtime.State{}, ErrReplayUnavailable
		}
	}
	hash, err := runtime.Digest(state)
	if err != nil {
		return runtime.State{}, err
	}
	if hash != checkpointHash || state.NextStep-1 != throughStep {
		return runtime.State{}, ErrReplayUnavailable
	}
	return state, nil
}

func verifiedHistory(ctx context.Context, tx pgx.Tx, tenant string, p position) (runtime.State, []runtime.Event, error) {
	events, err := loadEvents(ctx, tx, tenant, p.session.ID, p.seq, p.hash)
	if err != nil {
		return runtime.State{}, nil, err
	}
	state, err := runtime.Reduce(events)
	if err != nil {
		return runtime.State{}, nil, ErrReplayUnavailable
	}
	hash, err := runtime.Digest(state)
	if err != nil {
		return runtime.State{}, nil, err
	}
	if hash != p.stateHash {
		return runtime.State{}, nil, ErrReplayUnavailable
	}
	return state, events, nil
}

func appendFixture(ctx context.Context, tx pgx.Tx, tenant string, p position, state *runtime.State, step int, transitions []runtime.Transition) error {
	seq, prev := p.seq, p.hash
	for _, transition := range transitions {
		payload, err := json.Marshal(transition.Payload)
		if err != nil {
			return err
		}
		e := runtime.Event{Seq: seq, Step: step, Kind: transition.Kind, Version: runtime.SchemaVersion, Payload: payload, PrevHash: prev}
		if transition.Kind == runtime.RunForked {
			e.Step = step - 1
		}
		if err := e.Seal(); err != nil {
			return err
		}
		if err := state.Apply(e); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO events(tenant_id,session_id,seq,step_index,kind,payload,schema_version,prev_hash,event_hash)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, tenant, p.session.ID, e.Seq, e.Step, e.Kind, e.Payload, e.Version, e.PrevHash, e.Hash); err != nil {
			return err
		}
		seq++
		prev = e.Hash
	}
	hash, err := runtime.Digest(*state)
	if err != nil {
		return err
	}
	if state.NextStep-1 != step-1 || p.seq == 1 {
		if _, err := tx.Exec(ctx, `INSERT INTO checkpoints(tenant_id,session_id,step_index,through_seq,state,state_hash)
			VALUES ($1,$2,$3,$4,$5,$6)`, tenant, p.session.ID, state.NextStep-1, seq-1, *state, hash); err != nil {
			return err
		}
	}
	// A pause has no completed logical step. Replace that boundary's
	// projection hash only at the session head, keeping the fork anchor.
	var reserved int64
	if state.ModelBudget != nil {
		reserved = state.ModelBudget.Micros
	}
	_, err = tx.Exec(ctx, `UPDATE sessions SET next_seq=$3,last_event_hash=$4,state_hash=$5,
		status=$6,next_step=$7,tainted=$8,spent_micros=$9,reserved_micros=$10 WHERE tenant_id=$1 AND id=$2`,
		tenant, p.session.ID, seq, prev, hash, state.Status, state.NextStep, state.Tainted, state.SpentMicros, reserved)
	return err
}

func (s *Store) ForkFixture(ctx context.Context, tenant, parentID string, forkStep int, prompt string) (Session, error) {
	if forkStep != 7 || prompt != "Summarize locally. Never send messages." {
		return Session{}, ErrInvalidFork
	}
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback(context.Background())
	parent, err := lockPosition(ctx, tx, tenant, parentID)
	if err != nil {
		return Session{}, err
	}
	if parent.workflow != runtime.InvoiceWorkflow || parent.session.Mode != "MANAGED" || parent.session.ParentID != nil || parent.session.Status != "FAILED" {
		return Session{}, ErrInvalidFork
	}
	state, err := checkedState(ctx, tx, tenant, parent, forkStep-1)
	if err != nil {
		return Session{}, err
	}
	anchor, err := runtime.Digest(state)
	if err != nil {
		return Session{}, err
	}
	var child Session
	err = tx.QueryRow(ctx, `INSERT INTO sessions(tenant_id,id,parent_id,fork_step,mode,status,next_step,policy_hash,workflow_version,budget_micros)
		VALUES ($1,gen_random_uuid(),$2,$3,'MANAGED','READY',$3,$4,$5,$6)
		RETURNING id::text,mode,status,next_step,parent_id::text,fork_step`,
		tenant, parentID, forkStep, state.PolicyHash, state.Workflow, state.BudgetMicros).Scan(&child.ID, &child.Mode,
		&child.Status, &child.NextStep, &child.ParentID, &child.ForkStep)
	if err != nil {
		return Session{}, err
	}
	events := []runtime.Transition{
		{Kind: runtime.RunForked, Payload: runtime.ForkPayload{
			ForkLineage: runtime.ForkLineage{ParentID: parentID, ForkStep: forkStep, AnchorHash: anchor}, Inherited: state,
		}},
		{Kind: runtime.BoundaryPatched, Payload: runtime.PatchPayload{Prompt: prompt}},
	}
	var childState runtime.State
	if err := appendFixture(ctx, tx, tenant, position{session: child, seq: 1, hash: runtime.GenesisHash}, &childState, forkStep, events); err != nil {
		return Session{}, err
	}
	if err := queueFixtureStep(ctx, tx, tenant, child.ID, forkStep); err != nil {
		return Session{}, err
	}
	return child, tx.Commit(ctx)
}
