package store

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/json"
	"errors"

	"github.com/ratneshsingh-dul/AgentCircuit/internal/provider"
)

var ErrGuardStorageDisabled = errors.New("guard reply encryption is not configured")

// WithGuardReplyKey creates a store view on the same database pool. The caller
// owns the original pool and closes it once, after all views are done.
func (s *Store) WithGuardReplyKey(key []byte) (*Store, error) {
	if len(key) != 32 {
		return nil, errors.New("guard reply encryption requires a 32-byte key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	aead, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	return &Store{pool: s.pool, guardCipher: aead}, nil
}

type guardEnvelope struct {
	Version int    `json:"version"`
	Blob    []byte `json:"blob"`
}

func guardReplyAAD(tenant, id, key, hash string) []byte {
	// A fixed array of strings has an unambiguous, infallible JSON encoding.
	data, _ := json.Marshal([5]string{"guard-chat-reply-v1", tenant, id, key, hash})
	return data
}

func (s *Store) sealGuardReply(tenant, id, key, hash string, result provider.Result) (json.RawMessage, error) {
	if s.guardCipher == nil {
		return nil, ErrGuardStorageDisabled
	}
	plain, err := json.Marshal(result)
	if err != nil {
		return nil, err
	}
	nonce := make([]byte, s.guardCipher.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return nil, err
	}
	blob := s.guardCipher.Seal(nonce, nonce, plain, guardReplyAAD(tenant, id, key, hash))
	return json.Marshal(guardEnvelope{Version: 1, Blob: blob})
}

func (s *Store) openGuardReply(tenant, id, key, hash string, cached json.RawMessage) (provider.Result, error) {
	if s.guardCipher == nil {
		return provider.Result{}, ErrGuardStorageDisabled
	}
	var envelope guardEnvelope
	size := s.guardCipher.NonceSize()
	if err := json.Unmarshal(cached, &envelope); err != nil || envelope.Version != 1 || len(envelope.Blob) < size+s.guardCipher.Overhead() {
		return provider.Result{}, ErrReplayUnavailable
	}
	plain, err := s.guardCipher.Open(nil, envelope.Blob[:size], envelope.Blob[size:], guardReplyAAD(tenant, id, key, hash))
	if err != nil {
		return provider.Result{}, ErrReplayUnavailable
	}
	var result provider.Result
	if err := json.Unmarshal(plain, &result); err != nil {
		return provider.Result{}, ErrReplayUnavailable
	}
	return result, nil
}
