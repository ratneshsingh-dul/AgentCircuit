package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/ratneshsingh-dul/AgentCircuit/internal/runtime"
)

var ErrReplayUnavailable = errors.New("recorded history could not be verified")

const maxReplayEvents = 10_000

type RecordedReplay struct {
	SessionID  string        `json:"session_id"`
	Mode       string        `json:"mode"`
	State      runtime.State `json:"state"`
	StateHash  string        `json:"state_hash"`
	ThroughSeq int64         `json:"through_seq"`
}

// ReplayRecorded only reads PostgreSQL. It has no provider or broker dependency.
func (s *Store) ReplayRecorded(ctx context.Context, tenant, id string) (RecordedReplay, error) {
	tx, err := s.tenantTx(ctx, tenant)
	if err != nil {
		return RecordedReplay{}, err
	}
	defer tx.Rollback(context.Background())

	var nextSeq int64
	var lastHash string
	var stateHash *string
	var limit, spent, reserved int64
	err = tx.QueryRow(ctx, `SELECT next_seq,last_event_hash,state_hash,budget_micros,spent_micros,reserved_micros
		FROM sessions WHERE tenant_id=$1 AND id=$2 FOR SHARE`, tenant, id).
		Scan(&nextSeq, &lastHash, &stateHash, &limit, &spent, &reserved)
	if errors.Is(err, pgx.ErrNoRows) {
		return RecordedReplay{}, ErrNotFound
	}
	if err != nil {
		return RecordedReplay{}, err
	}
	if nextSeq <= 1 || nextSeq-1 > maxReplayEvents || stateHash == nil {
		return RecordedReplay{}, ErrReplayUnavailable
	}
	events, err := loadEvents(ctx, tx, tenant, id, nextSeq, lastHash)
	if err != nil {
		return RecordedReplay{}, err
	}
	state, err := runtime.Reduce(events)
	if err != nil {
		return RecordedReplay{}, fmt.Errorf("%w: %v", ErrReplayUnavailable, err)
	}
	digest, err := runtime.Digest(state)
	if err != nil {
		return RecordedReplay{}, err
	}
	var replayReserved int64
	if state.ModelBudget != nil {
		replayReserved = state.ModelBudget.Micros
	}
	if digest != *stateHash || limit != state.BudgetMicros || spent != state.SpentMicros || reserved != replayReserved {
		return RecordedReplay{}, ErrReplayUnavailable
	}
	return RecordedReplay{SessionID: id, Mode: "recorded", State: state, StateHash: digest, ThroughSeq: nextSeq - 1}, tx.Commit(ctx)
}

func loadEvents(ctx context.Context, tx pgx.Tx, tenant, id string, nextSeq int64, lastHash string) ([]runtime.Event, error) {
	if nextSeq <= 1 || nextSeq-1 > maxReplayEvents {
		return nil, ErrReplayUnavailable
	}
	rows, err := tx.Query(ctx, `SELECT seq,step_index,kind,payload,schema_version,prev_hash,event_hash
		FROM events WHERE tenant_id=$1 AND session_id=$2 ORDER BY seq LIMIT $3`,
		tenant, id, maxReplayEvents+1)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	events := make([]runtime.Event, 0, nextSeq-1)
	for rows.Next() {
		var event runtime.Event
		if err := rows.Scan(&event.Seq, &event.Step, &event.Kind, &event.Payload, &event.Version, &event.PrevHash, &event.Hash); err != nil {
			return nil, err
		}
		events = append(events, event)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if int64(len(events)) != nextSeq-1 || events[len(events)-1].Hash != lastHash {
		return nil, ErrReplayUnavailable
	}
	return events, nil
}
