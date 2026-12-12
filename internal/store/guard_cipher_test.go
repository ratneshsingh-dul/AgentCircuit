package store

import (
	"bytes"
	"encoding/json"
	"errors"
	"testing"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
)

func TestGuardReplyCipher(t *testing.T) {
	st, err := (&Store{}).WithGuardReplyKey(bytes.Repeat([]byte{7}, 32))
	if err != nil {
		t.Fatal(err)
	}
	want := provider.Result{Content: "private reply", FinishReason: "stop", Created: 42}
	blob, err := st.sealGuardReply("tenant-a", "session", "key", "hash", want)
	if err != nil {
		t.Fatal(err)
	}
	got, err := st.openGuardReply("tenant-a", "session", "key", "hash", blob)
	if err != nil || got != want || bytes.Contains(blob, []byte(want.Content)) {
		t.Fatal("reply failed authenticated round-trip")
	}
	for _, binding := range [][4]string{
		{"tenant-b", "session", "key", "hash"}, {"tenant-a", "other-session", "key", "hash"},
		{"tenant-a", "session", "other-key", "hash"}, {"tenant-a", "session", "key", "other-hash"},
	} {
		if _, err := st.openGuardReply(binding[0], binding[1], binding[2], binding[3], blob); !errors.Is(err, ErrReplayUnavailable) {
			t.Fatal("decrypted a reply under a different binding")
		}
	}
	second, err := st.sealGuardReply("tenant-a", "session", "key", "hash", want)
	if err != nil || bytes.Equal(second, blob) {
		t.Fatal("reply sealed twice with identical nonce")
	}
	var envelope guardEnvelope
	if err := json.Unmarshal(blob, &envelope); err != nil {
		t.Fatal(err)
	}
	envelope.Blob[len(envelope.Blob)-1] ^= 1
	corrupt, err := json.Marshal(envelope)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.openGuardReply("tenant-a", "session", "key", "hash", corrupt); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatal("accepted tampered ciphertext")
	}
	other, err := st.WithGuardReplyKey(bytes.Repeat([]byte{8}, 32))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := other.openGuardReply("tenant-a", "session", "key", "hash", blob); !errors.Is(err, ErrReplayUnavailable) {
		t.Fatal("decrypted a cached reply with a different key")
	}
}
