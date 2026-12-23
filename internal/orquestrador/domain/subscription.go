package domain

import "time"

// Subscription keeps the original cycle date separate from the next retry date.
// The current payment ID ties an unresolved charge to its existing cycle.
type Subscription struct {
	ID               string
	Input            Request
	IntervalDays     int
	Status           string
	NextChargeAt     time.Time
	CycleDue         time.Time
	FirstDecline     time.Time
	PaymentIDs       []string
	CurrentPaymentID string
	WaitingForReview bool
	Retry            int
	Due              time.Time
	RunUntil         time.Time
}

// Advance consumes the result of the linked payment. Successful
// cycles keep the original billing cadence and retries use the first decline time.
func (sub *Subscription) Advance(p Payment, now time.Time) {
	switch p.Status {
	case Captured, Partial, Refunded:
		sub.CycleDue = sub.CycleDue.AddDate(0, 0, sub.IntervalDays)
		sub.NextChargeAt = sub.CycleDue
		sub.CurrentPaymentID, sub.Retry, sub.FirstDecline = "", 0, time.Time{}
	case Declined:
		a := p.Attempts[len(p.Attempts)-1]
		code := ""
		if a.DeclineCode != nil {
			code = *a.DeclineCode
		}
		if (code != "insufficient_funds" && code != "do_not_honor") || sub.Retry == 3 {
			sub.Status, sub.Due, sub.NextChargeAt = PastDue, time.Time{}, time.Time{}
			return
		}
		if sub.FirstDecline.IsZero() {
			sub.FirstDecline = p.ResolvedAt
			if sub.FirstDecline.IsZero() {
				sub.FirstDecline = now
			}
			if sub.RunUntil.After(now) && sub.NextChargeAt.After(sub.FirstDecline) {
				sub.FirstDecline = sub.NextChargeAt
			}
		}
		sub.Retry++
		sub.NextChargeAt = sub.FirstDecline.Add(time.Duration(sub.Retry) * 24 * time.Hour)
		sub.CurrentPaymentID = ""
	default:
		sub.Due = now.Add(4 * time.Second)
		return
	}
	sub.Due = sub.NextChargeAt
	if !sub.NextChargeAt.After(sub.RunUntil) {
		sub.Due = now
	}
}
