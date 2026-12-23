// Package domain contains the rules for payments, refunds, and subscription cycles.
package domain

import (
	"errors"
	"time"
)

const (
	Processing = "PROCESSING"
	Captured   = "CAPTURED"
	Declined   = "DECLINED"
	Unknown    = "UNKNOWN"
	Partial    = "PARTIALLY_REFUNDED"
	Refunded   = "REFUNDED"
	Succeeded  = "SUCCEEDED"
	Failed     = "FAILED"
	Active     = "ACTIVE"
	PastDue    = "PAST_DUE"
)

// These errors describe business and state conflicts used across the boundaries.
var (
	ErrMissing  = errors.New("recurso não encontrado")
	ErrConflict = errors.New("conflito de gravação")
	ErrBalance  = errors.New("saldo insuficiente para estorno")
	ErrInvalid  = errors.New("dados inválidos")
)

// Request describes a charge. Amounts are stored as integer cents to avoid
// rounding in balance checks and formatted at the gateway boundary.
type Request struct {
	Amount      int64  `json:"amount"`
	Currency    string `json:"currency"`
	CardToken   string `json:"cardToken"`
	CustomerRef string `json:"customerRef"`
}

func (r Request) Valid() bool {
	return r.Amount > 0 && r.Amount <= 99999999999999 && len(r.Currency) == 3 &&
		len(r.CardToken) > 0 && len(r.CardToken) <= 512 && len(r.CustomerRef) > 0 && len(r.CustomerRef) <= 256
}

// Attempt records one gateway dispatch and the identifiers needed to look it up later.
type Attempt struct {
	ID          string  `json:"id"`
	Gateway     string  `json:"gateway"`
	Status      string  `json:"status"`
	DeclineCode *string `json:"declineCode"`
	Reference   string  `json:"providerReference"`
}

// PaymentReview records when automatic lookups ended and when evidence resolved the charge.
type PaymentReview struct {
	AttemptID  string
	Reason     string
	OpenedAt   time.Time
	ResolvedAt time.Time
}

// Payment groups attempts, refund reservations, and confirmed credits under
// one version so concurrent balance changes can be checked atomically.
type Payment struct {
	ID             string
	SubscriptionID string
	Input          Request
	Status         string
	WaitingSince   time.Time
	Attempts       []Attempt
	ResolvedAt     time.Time
	RefundedAmount int64
	AppliedRefunds map[string]int64
	Refunds        []Refund
	Phase          string
	Due            time.Time
	Tries          int
	ReconcileSince time.Time
	Review         *PaymentReview
}

// WaitStartedAt returns when the payment began waiting. For older records, use
// a persisted timestamp that cannot predate acceptance.
func (p Payment) WaitStartedAt() time.Time {
	switch {
	case !p.WaitingSince.IsZero():
		return p.WaitingSince
	case !p.ReconcileSince.IsZero():
		return p.ReconcileSince
	case p.Review != nil:
		return p.Review.OpenedAt
	case p.Phase == PhaseReady && len(p.Attempts) == 0:
		return p.Due
	default:
		return time.Time{}
	}
}

func (p Payment) ReviewOpen() bool {
	return p.Review != nil && p.Review.ResolvedAt.IsZero()
}

// nextDue exposes the earliest charge or refund action through the work index.
func (p Payment) NextDue() time.Time {
	due := p.Due
	for _, r := range p.Refunds {
		if !r.Due.IsZero() && (due.IsZero() || r.Due.Before(due)) {
			due = r.Due
		}
	}
	return due
}
