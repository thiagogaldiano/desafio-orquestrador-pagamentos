package orquestrador

import (
	"context"
	"errors"
	"strings"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// refundConfirmation records which local request owns a provider reference
// and who supplied the evidence when reconciliation was manual.
type refundConfirmation struct {
	PaymentID  string
	RefundID   string
	Gateway    string
	Reference  string
	Source     string
	Operator   string
	Evidence   string
	RecordedAt time.Time
}

// confirmRefund prepares the unique provider-reference record and releases the
// reservation in memory. Callers commit both records in one transaction.
func (s *Service) confirmRefund(ctx context.Context, p *domain.Payment, r *domain.Refund, confirmation refundConfirmation) (port.Entry, error) {
	if confirmation.Reference == "" {
		return port.Entry{}, domain.ErrInvalid
	}
	// Older payments can already have a confirmed refund without a reference record.
	for _, other := range p.Refunds {
		if other.ID != r.ID && other.Reference == confirmation.Reference {
			return port.Entry{}, domain.ErrConflict
		}
	}
	key := "refund-reference#" + confirmation.Gateway + "#" + confirmation.Reference
	if _, err := s.DB.Get(ctx, key); err == nil {
		return port.Entry{}, domain.ErrConflict
	} else if !errors.Is(err, domain.ErrMissing) {
		return port.Entry{}, err
	}
	// A matching webhook may already have applied the credit.
	if err := p.RecordRefund(confirmation.Gateway, confirmation.Reference, r.Amount); err != nil {
		return port.Entry{}, err
	}
	r.Confirm(confirmation.Reference)
	confirmation.PaymentID, confirmation.RefundID = p.ID, r.ID
	confirmation.RecordedAt = s.now()
	return entry(key, 0, confirmation, time.Time{}), nil
}

// ReconcileRefund links an already recorded provider confirmation to a refund in review.
// The operator must have independently verified the link and supply its evidence reference.
func (s *Service) ReconcileRefund(ctx context.Context, refundID, reference, operator, evidence string) (domain.Refund, error) {
	refundID, reference = strings.TrimSpace(refundID), strings.TrimSpace(reference)
	operator, evidence = strings.TrimSpace(operator), strings.TrimSpace(evidence)
	if !strings.HasPrefix(refundID, "ref_") || len(refundID) > 128 || reference == "" || len(reference) > 256 ||
		operator == "" || len(operator) > 128 || evidence == "" || len(evidence) > 256 {
		return domain.Refund{}, domain.ErrInvalid
	}
	_, paymentID, err := load[string](ctx, s.DB, "r#"+refundID)
	if err != nil {
		return domain.Refund{}, err
	}
	for range 12 {
		e, p, err := load[domain.Payment](ctx, s.DB, "p#"+paymentID)
		if err != nil {
			return domain.Refund{}, err
		}
		var r *domain.Refund
		for i := range p.Refunds {
			if p.Refunds[i].ID == refundID {
				r = &p.Refunds[i]
				break
			}
		}
		if r == nil {
			return domain.Refund{}, domain.ErrMissing
		}
		if r.Status == domain.Succeeded && r.Reference == reference {
			// Repeating the same reconciliation preserves the original audit record.
			return *r, nil
		}
		if r.Status != domain.Processing || r.Phase != domain.PhaseReview || len(p.Attempts) == 0 {
			return domain.Refund{}, domain.ErrConflict
		}
		gateway := p.Attempts[len(p.Attempts)-1].Gateway
		confirmed, ok := p.AppliedRefunds[gateway+"#"+reference]
		if !ok {
			return domain.Refund{}, errors.New("a referência ainda não foi confirmada neste pagamento")
		}
		if confirmed != r.Amount {
			return domain.Refund{}, domain.ErrConflict
		}
		confirmation, err := s.confirmRefund(ctx, &p, r, refundConfirmation{
			Gateway: gateway, Reference: reference, Source: "manual_review", Operator: operator, Evidence: evidence,
		})
		if errors.Is(err, domain.ErrConflict) {
			current, readErr := s.Refund(ctx, refundID)
			if readErr != nil {
				return domain.Refund{}, readErr
			}
			if current.Status == domain.Succeeded && current.Reference == reference {
				return current, nil
			}
		}
		if err != nil {
			return domain.Refund{}, err
		}
		err = s.DB.Write(ctx, confirmation, entry(e.ID, e.Version, p, p.NextDue()))
		if errors.Is(err, domain.ErrConflict) {
			continue
		}
		if err != nil {
			return domain.Refund{}, err
		}
		s.log().Info("estorno_conciliado", "payment_id", p.ID, "refund_id", r.ID, "gateway", gateway)
		return *r, nil
	}
	return domain.Refund{}, domain.ErrConflict
}
