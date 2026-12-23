package domain

import "time"

// Refund tracks an individual request. A processing refund reserves its amount
// until a definitive provider result or an audited reconciliation closes it.
type Refund struct {
	ID                   string
	Amount               int64
	Status               string
	Phase                string
	Reference            string
	Tries                int
	Due                  time.Time
	AwaitingConfirmation bool
}

// RecordRefund applies a provider credit once. A webhook and an HTTP response
// can both report the same reference and must agree on the amount.
func (p *Payment) RecordRefund(gateway, ref string, amount int64) error {
	key := gateway + "#" + ref
	if previous, exists := p.AppliedRefunds[key]; exists {
		if previous != amount {
			return ErrConflict
		}
		return nil
	}
	if amount <= 0 || amount > p.Input.Amount-p.RefundedAmount {
		return ErrBalance
	}
	if p.AppliedRefunds == nil {
		p.AppliedRefunds = make(map[string]int64)
	}
	p.AppliedRefunds[key] = amount
	p.RefundedAmount += amount
	p.Status = Partial
	if p.RefundedAmount == p.Input.Amount {
		p.Status = Refunded
	}
	return nil
}

// CanReserveRefund checks the captured balance after credits and pending reservations.
func (p Payment) CanReserveRefund(amount int64) bool {
	var reserved int64
	for _, refund := range p.Refunds {
		if refund.Status == Processing {
			reserved += refund.Amount
		}
	}
	return amount > 0 && (p.Status == Captured || p.Status == Partial) &&
		amount <= p.Input.Amount-p.RefundedAmount-reserved
}

// Confirm records a successful refund and releases its reservation.
func (r *Refund) Confirm(reference string) {
	r.Reference, r.Status, r.Due, r.Phase = reference, Succeeded, time.Time{}, ""
	r.AwaitingConfirmation = false
}

// ApplyUnconfirmedOutcome keeps the reservation if any earlier attempt could have succeeded.
func (r *Refund) ApplyUnconfirmedOutcome(out Outcome, replaySafe bool, maxAttempts int, now time.Time, retryDelay func(int) time.Duration) {
	if (out.Kind == Rejected || out.Kind == Unprocessed) && !r.AwaitingConfirmation && r.Phase != PhaseCheck {
		r.Status, r.Due, r.Phase = Failed, time.Time{}, ""
		return
	}
	r.AwaitingConfirmation = true
	r.Phase, r.Due = PhaseCheck, now.Add(retryDelay(r.Tries))
	if !replaySafe || r.Tries >= maxAttempts {
		r.Phase, r.Due = PhaseReview, time.Time{}
	}
}
