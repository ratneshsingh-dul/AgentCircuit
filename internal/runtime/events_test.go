package runtime

import (
	"encoding/json"
	"testing"
)

func TestEventCanonicalizationAndSchema(t *testing.T) {
	first := Event{Seq: 1, Kind: RunStarted, Version: SchemaVersion, PrevHash: GenesisHash,
		Payload: json.RawMessage(`{"budget_micros":100,"workflow_version":"invoice-v1","mode":"MANAGED","policy_hash":"p"}`)}
	if err := first.Seal(); err != nil {
		t.Fatal(err)
	}
	reordered := first
	reordered.Payload = json.RawMessage(`{"mode": "MANAGED", "policy_hash": "p", "workflow_version": "invoice-v1", "budget_micros": 100}`)
	if err := VerifyChain([]Event{reordered}); err != nil {
		t.Fatal(err)
	}
	reordered.Payload = json.RawMessage(`{"budget_micros":101}`)
	if err := VerifyChain([]Event{reordered}); err == nil {
		t.Fatal("accepted changed payload")
	}
	first.Version++
	if err := first.Seal(); err != nil {
		t.Fatal(err)
	}
	if _, err := Reduce([]Event{first}); err == nil {
		t.Fatal("accepted unsupported version with a valid hash")
	}
}
