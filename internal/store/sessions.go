package store

import (
	"context"
	"encoding/json"
	"errors"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var (
	ErrNotFound = errors.New("session not found")
	ErrConflict = errors.New("idempotency key already used with a different request")
)

type Session struct {
	ID       string  `json:"session_id"`
	Mode     string  `json:"mode"`
	Status   string  `json:"status"`
	NextStep int     `json:"next_step"`
	ParentID *string `json:"parent_id,omitempty"`
	ForkStep *int    `json:"fork_step,omitempty"`
}

type CreateSession struct {
	Mode         string `json:"mode"`
	Workflow     string `json:"workflow"`
	BudgetMicros int64  `json:"budget_micros"`
}

type Trace struct {
	Session    Session         `json:"session"`
	Budget     BudgetSummary   `json:"budget"`
	Events     []runtime.Event `json:"events"`
	NextCursor int64           `json:"next_cursor"`
}

type BudgetSummary struct {
	LimitMicros     int64 `json:"limit_micros"`
	SpentMicros     int64 `json:"spent_micros"`
	ReservedMicros  int64 `json:"reserved_micros"`
	AvailableMicros int64 `json:"available_micros"`
}

func (s *Store) Create(ctx context.Context, tenant, key, policyHash string, req CreateSession) (Session, error) {
	requestHash, err := runtime.Digest(req)
	if err != nil {
		return Session{}, err
	}
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return Session{}, err
	}
	defer tx.Rollback(context.Background())
	if _, err = tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))", tenant+"/create/"+key); err != nil {
		return Session{}, err
	}
	var storedHash string
	var result Session
	err = tx.QueryRow(ctx, `SELECT request_hash, response FROM session_create_idempotency
		WHERE tenant_id=$1 AND key=$2`, tenant, key).Scan(&storedHash, &result)
	switch {
	case err == nil:
		if storedHash != requestHash {
			return Session{}, ErrConflict
		}
		return result, tx.Commit(ctx)
	case !errors.Is(err, pgx.ErrNoRows):
		return Session{}, err
	}

	err = tx.QueryRow(ctx, `INSERT INTO sessions(tenant_id,id,mode,status,policy_hash,workflow_version,budget_micros)
		VALUES ($1,gen_random_uuid(),$2,'READY',$3,$4,$5)
		RETURNING id::text,mode,status,next_step`, tenant, req.Mode, policyHash, req.Workflow, req.BudgetMicros).
		Scan(&result.ID, &result.Mode, &result.Status, &result.NextStep)
	if err != nil {
		return Session{}, err
	}
	payload, err := json.Marshal(runtime.StartPayload{
		Mode: req.Mode, Workflow: req.Workflow, PolicyHash: policyHash, BudgetMicros: req.BudgetMicros,
	})
	if err != nil {
		return Session{}, err
	}
	event := runtime.Event{
		Seq: 1, Step: 0, Kind: runtime.RunStarted, Version: runtime.SchemaVersion,
		Payload: payload, PrevHash: runtime.GenesisHash,
	}
	if err := event.Seal(); err != nil {
		return Session{}, err
	}
	state, err := runtime.Reduce([]runtime.Event{event})
	if err != nil {
		return Session{}, err
	}
	stateHash, err := runtime.Digest(state)
	if err != nil {
		return Session{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO events (tenant_id,session_id,seq,step_index,kind,payload,schema_version,prev_hash,event_hash)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`, tenant, result.ID, event.Seq, event.Step, event.Kind, event.Payload, event.Version, event.PrevHash, event.Hash); err != nil {
		return Session{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO checkpoints (tenant_id,session_id,step_index,through_seq,state,state_hash)
		VALUES ($1,$2,0,1,$3,$4)`, tenant, result.ID, state, stateHash); err != nil {
		return Session{}, err
	}
	if _, err := tx.Exec(ctx, `UPDATE sessions SET next_seq=2,last_event_hash=$3,state_hash=$4
		WHERE tenant_id=$1 AND id=$2`, tenant, result.ID, event.Hash, stateHash); err != nil {
		return Session{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO session_create_idempotency(tenant_id,key,request_hash,session_id,response,expires_at)
		VALUES ($1,$2,$3,$4,$5,now() + interval '7 days')`, tenant, key, requestHash, result.ID, result); err != nil {
		return Session{}, err
	}
	return result, tx.Commit(ctx)
}

func (s *Store) Trace(ctx context.Context, tenant, id string, cursor int64, limit int) (Trace, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return Trace{}, err
	}
	defer tx.Rollback(context.Background())
	result := Trace{Events: []runtime.Event{}, NextCursor: cursor}
	err = tx.QueryRow(ctx, `SELECT id::text,mode,status,next_step,parent_id::text,fork_step,
		budget_micros,spent_micros,reserved_micros,budget_micros-spent_micros-reserved_micros
		FROM sessions WHERE tenant_id=$1 AND id=$2 FOR SHARE`, tenant, id).Scan(
		&result.Session.ID, &result.Session.Mode, &result.Session.Status, &result.Session.NextStep,
		&result.Session.ParentID, &result.Session.ForkStep,
		&result.Budget.LimitMicros, &result.Budget.SpentMicros, &result.Budget.ReservedMicros, &result.Budget.AvailableMicros,
	)
	if errors.Is(err, pgx.ErrNoRows) {
		return Trace{}, ErrNotFound
	}
	if err != nil {
		return Trace{}, err
	}
	rows, err := tx.Query(ctx, `SELECT seq,step_index,kind,payload,schema_version,prev_hash,event_hash
		FROM events WHERE tenant_id=$1 AND session_id=$2 AND seq>$3 ORDER BY seq LIMIT $4`, tenant, id, cursor, limit)
	if err != nil {
		return Trace{}, err
	}
	defer rows.Close()
	for rows.Next() {
		var e runtime.Event
		if err := rows.Scan(&e.Seq, &e.Step, &e.Kind, &e.Payload, &e.Version, &e.PrevHash, &e.Hash); err != nil {
			return Trace{}, err
		}
		e.Payload, err = runtime.FixtureTracePayload(e)
		if err != nil {
			return Trace{}, err
		}
		result.NextCursor = e.Seq
		result.Events = append(result.Events, e)
	}
	if err := rows.Err(); err != nil {
		return Trace{}, err
	}
	return result, tx.Commit(ctx)
}
