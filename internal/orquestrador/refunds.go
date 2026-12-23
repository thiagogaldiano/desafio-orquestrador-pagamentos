package orquestrador

import (
	"context"
	"errors"
	"strings"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// Bound automatic retries before escalating an unresolved refund to manual review.
const maxRefundAttempts = 8

// processRefund picks a due refund from the payment document used for balance reservations.
func (s *Service) processRefund(ctx context.Context, e port.Entry, p domain.Payment, now time.Time) error {
	for i, r := range p.Refunds {
		if r.Due.IsZero() || r.Due.After(now) {
			continue
		}
		return s.dispatchRefund(ctx, e, p, i, now)
	}
	return nil
}

func (s *Service) dispatchRefund(ctx context.Context, e port.Entry, p domain.Payment, i int, now time.Time) error {
	r := &p.Refunds[i]
	a := p.Attempts[len(p.Attempts)-1]
	g, err := s.gateway(a.Gateway)
	if err != nil {
		return err
	}
	// A refund issued directly by the provider may have consumed the reserved balance.
	if r.Phase == domain.PhaseReady && r.Amount > p.Input.Amount-p.RefundedAmount {
		return s.finishRefund(ctx, e.ID, r.ID, g, domain.Outcome{Kind: domain.Rejected, Code: "refund_balance_changed"})
	}
	// A previous dispatch may have succeeded, so replay requires provider idempotency.
	if r.Phase != domain.PhaseReady && (!g.ReplaySafe() || r.Tries >= maxRefundAttempts) {
		return s.finishRefund(ctx, e.ID, r.ID, g, domain.Outcome{Kind: domain.Uncertain})
	}
	if r.Phase != domain.PhaseReady {
		// The earlier attempt may have reached the gateway before a crash or timeout.
		r.AwaitingConfirmation = true
	}
	r.Tries++
	r.Phase, r.Due = domain.PhaseSent, now.Add(lease)
	if err := s.DB.Write(ctx, entry(e.ID, e.Version, p, p.NextDue())); err != nil {
		return err
	}
	s.log().Info("estorno_iniciado", "payment_id", p.ID, "refund_id", r.ID, "gateway", g.Name())
	started := time.Now()
	out := g.Refund(ctx, a.Reference, r.ID, r.Amount)
	s.log().Info("gateway_respondeu_estorno", "payment_id", p.ID, "refund_id", r.ID, "gateway", g.Name(),
		"resultado", out.Kind, "duration_ms", time.Since(started).Milliseconds())
	return s.finishRefund(ctx, e.ID, r.ID, g, out)
}

// finishRefund persists the result and keeps the reservation if an earlier
// dispatch could have succeeded. A rejection on a later call only describes
// that call.
func (s *Service) finishRefund(ctx context.Context, id, refundID string, gateway port.Gateway, out domain.Outcome) error {
	for range 12 {
		e, p, err := load[domain.Payment](ctx, s.DB, id)
		if err != nil {
			return err
		}
		var r *domain.Refund
		for i := range p.Refunds {
			if p.Refunds[i].ID == refundID {
				r = &p.Refunds[i]
				break
			}
		}
		if r == nil || r.Status != domain.Processing {
			return nil
		}
		records := make([]port.Entry, 0, 2)
		switch {
		case out.Kind == domain.Approved:
			confirmation, err := s.confirmRefund(ctx, &p, r, refundConfirmation{
				Gateway: gateway.Name(), Reference: out.Reference, Source: "gateway_response",
			})
			if err != nil {
				return err
			}
			records = append(records, confirmation)
		default:
			r.ApplyUnconfirmedOutcome(out, gateway.ReplaySafe(), maxRefundAttempts, s.now(), backoff)
		}
		err = s.DB.Write(ctx, append(records, entry(e.ID, e.Version, p, p.NextDue()))...)
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		if err == nil {
			log := s.log().With("payment_id", p.ID, "refund_id", r.ID, "gateway", gateway.Name(), "status", r.Status)
			if r.Phase == domain.PhaseReview {
				log.Warn("estorno_requer_conciliacao")
			} else if r.AwaitingConfirmation {
				log.Warn("estorno_aguardando_confirmacao", "resultado", out.Kind, "next_retry_at", r.Due)
			} else {
				log.Info("estorno_atualizado")
			}
		}
		return err
	}
	return domain.ErrConflict
}

// ApplyEvent stores a webhook marker and its state change in the same transaction.
// This permits redelivery after a crash without applying the event twice.
func (s *Service) ApplyEvent(ctx context.Context, gateway string, event port.Event) error {
	paymentID, _, ok := strings.Cut(event.AttemptID, ":")
	if !ok || event.ID == "" || event.ChargeID == "" || !strings.HasPrefix(paymentID, "pay_") {
		return domain.ErrInvalid
	}
	eventKey := "event#" + gateway + "#" + event.ID
	for range 12 {
		if _, err := s.DB.Get(ctx, eventKey); err == nil {
			s.log().Info("webhook_duplicado", "payment_id", paymentID, "gateway", gateway)
			return nil
		} else if !errors.Is(err, domain.ErrMissing) {
			return err
		}

		e, p, err := load[domain.Payment](ctx, s.DB, "p#"+paymentID)
		if err != nil {
			return err
		}
		if len(p.Attempts) == 0 {
			return domain.ErrMissing
		}
		a := p.Attempts[len(p.Attempts)-1]
		changed := false
		if a.ID == event.AttemptID && a.Gateway == gateway && (a.Reference == "" || a.Reference == event.ChargeID) {
			switch event.Type {
			case "charge.succeeded":
				changed = s.applyCharge(&p, a.ID, domain.Outcome{Kind: domain.Approved, Reference: event.ChargeID})
			case "charge.failed":
				changed = s.applyCharge(&p, a.ID, domain.Outcome{Kind: domain.Rejected, Reference: event.ChargeID, Code: event.Code})
			case "refund.succeeded":
				if event.RefundID == "" {
					return domain.ErrInvalid
				}
				if a.Status == domain.Declined || a.Status == domain.Failed {
					return domain.ErrConflict
				}
				s.applyCharge(&p, a.ID, domain.Outcome{Kind: domain.Approved, Reference: event.ChargeID})
				// The provider refund ID confirms the credit. Linking it to a
				// local request also requires evidence of that association.
				if err := p.RecordRefund(gateway, event.RefundID, event.RefundAmount); err != nil {
					return err
				}
				changed = true
			default:
				return domain.ErrInvalid
			}
		}
		records := []port.Entry{entry(eventKey, 0, paymentID, time.Time{})}
		if changed {
			updates, err := s.paymentTransitionEntries(ctx, e, p)
			if err != nil {
				return err
			}
			records = append(records, updates...)
		}
		err = s.DB.Write(ctx, records...)
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		if err == nil {
			s.log().Info("webhook_processado", "payment_id", paymentID, "event_id", event.ID, "gateway", gateway, "type", event.Type)
			if changed {
				s.logTransition(p)
			}
		}
		return err
	}
	return domain.ErrConflict
}
