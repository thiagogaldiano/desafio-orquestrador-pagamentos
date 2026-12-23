package domain

import "time"

const (
	PhaseReady  = "ready"
	PhaseSent   = "sent"
	PhaseCheck  = "check"
	PhaseReview = "review"
)

// Outcome translates provider responses into the decisions used by the worker.
// A lookup with no match remains distinct from an explicit rejection.
type Outcome struct {
	Kind      string
	Code      string
	Reference string
}

const (
	Approved    = "approved"
	Rejected    = "rejected"
	Unprocessed = "unprocessed"
	Pending     = "pending"
	Uncertain   = "uncertain"
	Absent      = "absent"
)

// ChargePolicy provides the gateway count, reconciliation deadline, and retry timing
// used to schedule charge outcomes.
type ChargePolicy struct {
	GatewayCount          int
	ReconciliationTimeout time.Duration
	RetryDelay            func(int) time.Duration
}

// ApplyChargeOutcome interprets the latest attempt's outcome and chooses the next
// action. Completed attempts retain their result when late responses arrive.
func (p *Payment) ApplyChargeOutcome(attemptID string, out Outcome, now time.Time, policy ChargePolicy) bool {
	if len(p.Attempts) == 0 {
		return false
	}
	a := &p.Attempts[len(p.Attempts)-1]
	if a.ID != attemptID || a.Status == Captured || a.Status == Declined || a.Status == Failed {
		return false
	}
	if p.Phase == PhaseReview && out.Kind != Approved && out.Kind != Rejected {
		return false
	}
	if p.Review != nil && p.Review.AttemptID == a.ID && p.Review.ResolvedAt.IsZero() &&
		(out.Kind == Approved || out.Kind == Rejected) {
		p.Review.ResolvedAt = now
	}
	if out.Reference != "" {
		a.Reference = out.Reference
	}
	switch out.Kind {
	case Approved:
		a.Status, p.Status, p.Phase, p.Due = Captured, Captured, "", time.Time{}
		p.ResolvedAt = now
	case Rejected, Unprocessed:
		a.Status = Declined
		if out.Kind == Unprocessed {
			a.Status = Failed
		}
		a.DeclineCode = &out.Code
		if (out.Kind == Unprocessed || out.Code == "do_not_honor") && policy.GatewayCount > 0 && len(p.Attempts)%policy.GatewayCount != 0 {
			p.Status, p.Phase, p.Due = Processing, PhaseReady, now
		} else if out.Kind == Unprocessed {
			// All providers said they did not charge. Start a fresh round after backoff.
			p.Status, p.Phase, p.Due = Unknown, PhaseReady, now.Add(policy.RetryDelay(len(p.Attempts)))
		} else {
			p.Status, p.Phase, p.Due = Declined, "", time.Time{}
			p.ResolvedAt = now
		}
	case Pending:
		a.Status, p.Status = Processing, Processing
		p.Phase, p.Due = PhaseCheck, now.Add(policy.RetryDelay(p.Tries))
	default:
		a.Status, p.Status = Unknown, Unknown
		p.Phase, p.Due = PhaseCheck, now.Add(policy.RetryDelay(p.Tries))
		if !p.ReconcileSince.IsZero() {
			p.scheduleReview(a.ID, now, policy.ReconciliationTimeout)
		}
	}
	return true
}

// scheduleReview stops automatic lookups at the configured deadline.
// The open review keeps the outcome uncertain until conclusive evidence arrives.
func (p *Payment) scheduleReview(attemptID string, now time.Time, window time.Duration) {
	deadline := p.ReconcileSince.Add(window)
	// Even a deadline shorter than the HTTP timeout allows one status lookup.
	if p.Tries > 1 && !now.Before(deadline) {
		p.Review = &PaymentReview{
			AttemptID: attemptID, Reason: "gateway_confirmation_deadline", OpenedAt: now,
		}
		p.Phase, p.Due = PhaseReview, time.Time{}
	} else if p.Due.After(deadline) {
		p.Due = deadline
		if p.Due.Before(now) {
			p.Due = now
		}
	}
}
