package orquestrador

import (
	"context"
	"errors"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// CreateSubscription makes the first cycle eligible immediately and stores
// the subscription and its idempotency binding together.
func (s *Service) CreateSubscription(ctx context.Context, key string, in domain.Request, interval int) (string, error) {
	if !validKey(key) || !in.Valid() || interval <= 0 || interval > 36500 {
		return "", domain.ErrInvalid
	}
	now := s.now()
	sub := domain.Subscription{
		ID: newID("sub"), Input: in, IntervalDays: interval, Status: domain.Active,
		Due: now, NextChargeAt: now, CycleDue: now, PaymentIDs: []string{},
	}
	return s.create(ctx, "subscription", key, struct {
		domain.Request
		Interval int
	}{in, interval}, subscriptionEntry(sub, 0))
}

// Subscription reads the current schedule and its associated payments.
func (s *Service) Subscription(ctx context.Context, id string) (domain.Subscription, error) {
	_, sub, err := load[domain.Subscription](ctx, s.DB, "s#"+id)
	return sub, err
}

// subscriptionEntry keeps the billing date available for renewal queries while
// the work index only includes subscriptions with scheduled work.
func subscriptionEntry(sub domain.Subscription, version int64) port.Entry {
	e := entry("s#"+sub.ID, version, sub, sub.Due)
	if sub.Status == domain.Active {
		e.Renewal = sub.NextChargeAt
	}
	return e
}

// processSubscription reports whether it persisted newly eligible work.
func (s *Service) processSubscription(ctx context.Context, id string, through time.Time) (bool, error) {
	e, sub, err := load[domain.Subscription](ctx, s.DB, id)
	if err != nil {
		return false, err
	}
	now := s.now()
	if sub.Status != domain.Active {
		return false, nil
	}
	horizonChanged := through.After(now) && through.After(sub.RunUntil)
	if horizonChanged {
		sub.RunUntil = through
	}
	if sub.WaitingForReview {
		// A delayed SQS delivery can arrive after suspension. Only an explicit
		// renewal request with a later cutoff needs to update the paused record.
		if horizonChanged {
			return false, s.DB.Write(ctx, subscriptionEntry(sub, e.Version))
		}
		return false, nil
	}
	horizon := now
	if sub.RunUntil.After(now) {
		horizon = sub.RunUntil
	}
	if sub.CurrentPaymentID != "" {
		if sub.Due.After(now) && !through.After(now) {
			return false, nil
		}
		payment, p, err := load[domain.Payment](ctx, s.DB, "p#"+sub.CurrentPaymentID)
		if err != nil {
			return false, err
		}
		if p.ReviewOpen() {
			// Backfill the reverse link for existing cycles. Writing both
			// versions also protects against a concurrent confirmation.
			if p.SubscriptionID != "" && p.SubscriptionID != sub.ID {
				return false, domain.ErrConflict
			}
			p.SubscriptionID = sub.ID
			sub.WaitingForReview, sub.Due = true, time.Time{}
			return false, s.DB.Write(ctx, subscriptionEntry(sub, e.Version), entry(payment.ID, payment.Version, p, p.NextDue()))
		}
		sub.Advance(p, now)
	} else {
		if sub.NextChargeAt.After(horizon) {
			return false, nil
		}
		paymentID := newID("pay")
		p := newPayment(paymentID, sub.Input, now)
		p.SubscriptionID = sub.ID
		sub.CurrentPaymentID = paymentID
		sub.PaymentIDs = append(sub.PaymentIDs, paymentID)
		sub.Due = now.Add(2 * time.Second)
		// Link the cycle and its payment atomically so two workers cannot create
		// separate charges for the same renewal.
		err := s.DB.Write(ctx, subscriptionEntry(sub, e.Version), entry("p#"+paymentID, 0, p, p.Due))
		if err == nil {
			s.log().Info("ciclo_criado", "subscription_id", sub.ID, "payment_id", paymentID, "cycle_due_at", sub.CycleDue, "retry", sub.Retry)
		}
		return err == nil, err
	}
	err = s.DB.Write(ctx, subscriptionEntry(sub, e.Version))
	if err == nil {
		s.log().Info("assinatura_atualizada", "subscription_id", sub.ID, "status", sub.Status, "next_charge_at", sub.NextChargeAt, "retry", sub.Retry)
	}
	return err == nil && !sub.Due.IsZero() && !sub.Due.After(now), err
}

// paymentTransitionEntries includes subscription suspension or resumption in
// the payment transaction. A crash after commit preserves the next billing action.
func (s *Service) paymentTransitionEntries(ctx context.Context, e port.Entry, p domain.Payment) ([]port.Entry, error) {
	records := []port.Entry{entry(e.ID, e.Version, p, p.NextDue())}
	if p.SubscriptionID == "" || p.Review == nil {
		return records, nil
	}
	waiting := p.ReviewOpen()
	if !waiting && p.Status != domain.Captured && p.Status != domain.Partial && p.Status != domain.Refunded && p.Status != domain.Declined {
		return records, nil
	}
	subscription, sub, err := load[domain.Subscription](ctx, s.DB, "s#"+p.SubscriptionID)
	if errors.Is(err, domain.ErrMissing) {
		return records, nil
	}
	if err != nil {
		return nil, err
	}
	if sub.Status != domain.Active || sub.CurrentPaymentID != p.ID || sub.WaitingForReview == waiting {
		return records, nil
	}
	sub.WaitingForReview = waiting
	sub.Due = time.Time{}
	if !waiting {
		sub.Due = s.now()
	}
	return append(records, subscriptionEntry(sub, subscription.Version)), nil
}

// RunRenewals makes only the subscriptions indexed through the supplied time eligible.
// It returns the number successfully scheduled even when some writes exhaust their retries.
func (s *Service) RunRenewals(ctx context.Context, through time.Time) (int, error) {
	records, err := s.DB.Renewals(ctx, through)
	if err != nil {
		return 0, err
	}
	count := 0
	var incomplete bool
	for _, e := range records {
		scheduled, err := s.processSubscription(ctx, e.ID, through)
		for tries := 1; tries < 8 && errors.Is(err, domain.ErrConflict); tries++ {
			scheduled, err = s.processSubscription(ctx, e.ID, through)
		}
		switch {
		case errors.Is(err, domain.ErrConflict):
			incomplete = true
			s.log().Warn("renovacao_conflitos_esgotados", "work_id", e.ID)
		case errors.Is(err, domain.ErrMissing):
			// The renewal index can still contain a removed subscription.
		case err != nil:
			return count, err
		case scheduled:
			count++
		}
	}
	if incomplete {
		return count, domain.ErrConflict
	}
	return count, nil
}
