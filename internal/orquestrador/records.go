// Package orquestrador coordinates payments, refunds, and subscription renewals
// through durable state and asynchronous processing.
package orquestrador

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"time"

	"desafio/internal/orquestrador/port"
)

// binding records the resource created for an idempotency key and the
// request fingerprint used to detect conflicting reuse.
type binding struct {
	Fingerprint string
	ID          string
}

func newID(prefix string) string {
	var b [16]byte
	rand.Read(b[:])
	return prefix + "_" + hex.EncodeToString(b[:])
}

func entry(id string, version int64, body any, due time.Time) port.Entry {
	raw, err := json.Marshal(body)
	if err != nil {
		panic(err) // Persisted types are internal and JSON-serializable.
	}
	return port.Entry{ID: id, Version: version, Body: raw, Due: due}
}

func load[T any](ctx context.Context, db port.Store, id string) (port.Entry, T, error) {
	var value T
	e, err := db.Get(ctx, id)
	if err == nil {
		err = json.Unmarshal(e.Body, &value)
	}
	return e, value, err
}
