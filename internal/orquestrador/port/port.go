// Package port defines the storage, queue, and gateway interfaces used by the application.
package port

import (
	"context"
	"encoding/json"
	"time"

	"desafio/internal/orquestrador/domain"
)

// Entry is a versioned DynamoDB document. Nonzero timestamps opt the document
// into the work or renewal index.
type Entry struct {
	ID      string
	Version int64
	Body    json.RawMessage
	Due     time.Time
	Renewal time.Time
}

// Store handles atomic version checks and indexed scheduling for payment state.
type Store interface {
	Get(context.Context, string) (Entry, error)
	Write(context.Context, ...Entry) error
	Ready(context.Context, time.Time, int32) ([]Entry, error)
	Renewals(context.Context, time.Time) ([]Entry, error)
	Postpone(context.Context, Entry, time.Time) error
}

// Queue carries document IDs as work notifications. Workers load the current
// document from the store on each delivery.
type Queue interface {
	Send(context.Context, string) error
	Receive(context.Context) ([]Delivery, error)
	Delete(context.Context, Delivery) error
}

type Delivery struct {
	ID      string
	Receipt string
}

// Gateway keeps provider-specific protocols behind a shared processing contract.
type Gateway interface {
	Name() string
	ReplaySafe() bool
	Charge(context.Context, domain.Request, string) domain.Outcome
	Query(context.Context, string) domain.Outcome
	Refund(context.Context, string, string, int64) domain.Outcome
}

// Event carries the provider identifiers used to match and deduplicate webhooks.
type Event struct {
	ID           string `json:"id"`
	Type         string `json:"type"`
	ChargeID     string `json:"charge_id"`
	AttemptID    string `json:"attempt_id"`
	Code         string `json:"code"`
	RefundID     string `json:"refund_id"`
	RefundAmount int64  `json:"refund_amount"`
}
