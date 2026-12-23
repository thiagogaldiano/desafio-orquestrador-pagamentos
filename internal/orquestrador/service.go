package orquestrador

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// The worker lease bounds ownership of a gateway attempt.
const lease = 15 * time.Second

// DefaultBorealReconciliationTimeout bounds automatic status lookups.
const DefaultBorealReconciliationTimeout = 10 * time.Minute

type Service struct {
	DB                          port.Store
	Queue                       port.Queue
	Gateways                    []port.Gateway
	Log                         *slog.Logger
	Now                         func() time.Time
	BorealReconciliationTimeout time.Duration
}

func (s *Service) now() time.Time {
	if s.Now != nil {
		return s.Now().UTC()
	}
	return time.Now().UTC()
}

func (s *Service) log() *slog.Logger {
	if s.Log != nil {
		return s.Log
	}
	return slog.Default()
}

// fingerprint uses the decoded request so equivalent JSON formatting can reuse
// the same idempotency key.
func fingerprint(v any) string {
	body, _ := json.Marshal(v)
	hash := sha256.Sum256(body)
	return hex.EncodeToString(hash[:])
}

func validKey(key string) bool {
	return strings.TrimSpace(key) != "" && len(key) <= 256
}

func (s *Service) existing(ctx context.Context, key, hash string) (string, error) {
	_, b, err := load[binding](ctx, s.DB, key)
	if err != nil {
		return "", err
	}
	if b.Fingerprint != hash {
		return "", domain.ErrConflict
	}
	return b.ID, nil
}

// create commits the idempotency binding and the work document together.
// This leaves enough state to publish the work after an API process restart.
func (s *Service) create(ctx context.Context, scope, key string, input any, work port.Entry) (string, error) {
	id := strings.TrimPrefix(work.ID, "p#")
	id = strings.TrimPrefix(id, "s#")
	mapping := "i#" + scope + "#" + fingerprint(key)
	hash := fingerprint(input)
	for attempt := range 12 {
		err := s.DB.Write(ctx, entry(mapping, 0, binding{Fingerprint: hash, ID: id}, time.Time{}), work)
		if err == nil {
			return id, nil
		}
		// A failed response can hide a successful commit.
		found, check := s.existing(ctx, mapping, hash)
		if check == nil {
			s.log().Info("requisicao_idempotente", "operacao", scope, "id", found)
			return found, nil
		}
		if errors.Is(check, domain.ErrConflict) {
			s.log().Warn("conflito_idempotencia", "operacao", scope)
			return "", check
		}
		if !errors.Is(err, domain.ErrConflict) || !errors.Is(check, domain.ErrMissing) {
			return "", err
		}
		sleepUntil(ctx, time.Duration(attempt+1)*5*time.Millisecond)
		if ctx.Err() != nil {
			return "", ctx.Err()
		}
	}
	return "", domain.ErrConflict
}

func newPayment(id string, in domain.Request, now time.Time) domain.Payment {
	return domain.Payment{
		ID: id, Input: in, Status: domain.Processing, WaitingSince: now,
		Attempts: []domain.Attempt{}, Phase: domain.PhaseReady, Due: now,
	}
}

// CreatePayment durably accepts a charge for asynchronous processing.
func (s *Service) CreatePayment(ctx context.Context, key string, in domain.Request) (string, error) {
	if !validKey(key) || !in.Valid() {
		return "", domain.ErrInvalid
	}
	p := newPayment(newID("pay"), in, s.now())
	id, err := s.create(ctx, "payment", key, in, entry("p#"+p.ID, 0, p, p.Due))
	if err == nil {
		s.log().Info("pagamento_aceito", "payment_id", id, "status", domain.Processing)
	}
	return id, err
}

// Payment reads the committed payment state and attempt history.
func (s *Service) Payment(ctx context.Context, id string) (domain.Payment, error) {
	_, p, err := load[domain.Payment](ctx, s.DB, "p#"+id)
	return p, err
}

// CreateRefund reserves available funds before scheduling the provider call.
// The payment version keeps concurrent requests from spending the same balance.
func (s *Service) CreateRefund(ctx context.Context, paymentID, key string, amount int64) (string, error) {
	if !validKey(key) || amount <= 0 {
		return "", domain.ErrInvalid
	}
	mapID := "i#refund#" + paymentID + "#" + fingerprint(key)
	hash := fingerprint(amount)
	for range 12 {
		id, err := s.existing(ctx, mapID, hash)
		if err == nil || !errors.Is(err, domain.ErrMissing) {
			return id, err
		}
		e, p, err := load[domain.Payment](ctx, s.DB, "p#"+paymentID)
		if err != nil {
			return "", err
		}
		if !p.CanReserveRefund(amount) {
			if id, replay := s.existing(ctx, mapID, hash); !errors.Is(replay, domain.ErrMissing) {
				return id, replay
			}
			return "", domain.ErrBalance
		}
		r := domain.Refund{ID: newID("ref"), Amount: amount, Status: domain.Processing, Phase: domain.PhaseReady, Due: s.now()}
		p.Refunds = append(p.Refunds, r)
		err = s.DB.Write(ctx,
			entry(e.ID, e.Version, p, p.NextDue()),
			entry(mapID, 0, binding{Fingerprint: hash, ID: r.ID}, time.Time{}),
			entry("r#"+r.ID, 0, p.ID, time.Time{}),
		)
		if err == nil {
			s.log().Info("estorno_reservado", "payment_id", p.ID, "refund_id", r.ID, "amount", amount)
			return r.ID, nil
		}
		if !errors.Is(err, domain.ErrConflict) {
			if id, check := s.existing(ctx, mapID, hash); check == nil {
				return id, nil
			}
			return "", err
		}
	}
	return "", domain.ErrConflict
}

// Refund uses the refund-to-payment mapping to retrieve the request by ID.
func (s *Service) Refund(ctx context.Context, id string) (domain.Refund, error) {
	_, paymentID, err := load[string](ctx, s.DB, "r#"+id)
	if err != nil {
		return domain.Refund{}, err
	}
	p, err := s.Payment(ctx, paymentID)
	if err != nil {
		return domain.Refund{}, err
	}
	for _, r := range p.Refunds {
		if r.ID == id {
			return r, nil
		}
	}
	return domain.Refund{}, domain.ErrMissing
}

func (s *Service) gateway(name string) (port.Gateway, error) {
	for _, g := range s.Gateways {
		if g.Name() == name {
			return g, nil
		}
	}
	return nil, fmt.Errorf("gateway da tentativa indisponível na configuração")
}

// Process dispatches a work notification by document type. A missing document
// or a version conflict can occur when messages are delivered concurrently.
func (s *Service) Process(ctx context.Context, id string) error {
	var err error
	switch {
	case strings.HasPrefix(id, "p#"):
		err = s.processPayment(ctx, id)
	case strings.HasPrefix(id, "s#"):
		_, err = s.processSubscription(ctx, id, s.now())
	default:
		s.log().Warn("mensagem_fila_invalida")
	}
	if errors.Is(err, domain.ErrMissing) || errors.Is(err, domain.ErrConflict) {
		return nil
	}
	return err
}

func (s *Service) processPayment(ctx context.Context, id string) error {
	e, p, err := load[domain.Payment](ctx, s.DB, id)
	if err != nil {
		return err
	}
	now := s.now()
	if p.Due.IsZero() || p.Due.After(now) {
		return s.processRefund(ctx, e, p, now)
	}
	if p.WaitingSince.IsZero() {
		// Preserve the best available timestamp before rescheduling older records.
		p.WaitingSince = p.WaitStartedAt()
		if p.WaitingSince.IsZero() {
			p.WaitingSince = now
		}
	}
	newAttempt := p.Phase == domain.PhaseReady
	if newAttempt {
		if len(s.Gateways) == 0 {
			return errors.New("nenhum gateway configurado")
		}
		p.Attempts = append(p.Attempts, domain.Attempt{
			ID:      fmt.Sprintf("%s:%d", p.ID, len(p.Attempts)+1),
			Gateway: s.Gateways[len(p.Attempts)%len(s.Gateways)].Name(), Status: domain.Processing,
		})
		p.Tries = 0
		p.ReconcileSince = time.Time{}
	}
	a := p.Attempts[len(p.Attempts)-1]
	g, err := s.gateway(a.Gateway)
	if err != nil {
		return err
	}
	if !g.ReplaySafe() && p.ReconcileSince.IsZero() {
		p.ReconcileSince = now
		if p.Phase == domain.PhaseSent {
			// Recover records persisted by a worker before the timeout was tracked.
			p.ReconcileSince = p.Due.Add(-lease)
		}
	}
	p.Tries++
	// Persist the attempt and its lease before sending money-moving requests.
	// On recovery, the next worker can look up this exact attempt.
	p.Phase, p.Due = domain.PhaseSent, now.Add(lease)
	if err := s.DB.Write(ctx, entry(e.ID, e.Version, p, p.NextDue())); err != nil {
		return err
	}

	log := s.log().With("payment_id", p.ID, "attempt_id", a.ID, "gateway", g.Name())
	started := time.Now()
	var out domain.Outcome
	if newAttempt {
		log.Info("cobranca_iniciada")
		out = g.Charge(ctx, p.Input, a.ID)
	} else {
		log.Info("reconciliacao_iniciada", "retry", p.Tries)
		out = g.Query(ctx, a.ID)
		// Only an idempotent provider supports replay after an empty lookup.
		if out.Kind == domain.Absent && g.ReplaySafe() && ctx.Err() == nil {
			out = g.Charge(ctx, p.Input, a.ID)
		}
		if out.Kind == domain.Unprocessed {
			out.Kind = domain.Uncertain
		}
	}
	log.Info("gateway_respondeu", "resultado", out.Kind, "failure_reason", safeReason(out.Code), "duration_ms", time.Since(started).Milliseconds())
	return s.finishPayment(ctx, e.ID, a.ID, out)
}

// finishPayment rereads the payment because a webhook can change it while
// the provider request is in flight.
func (s *Service) finishPayment(ctx context.Context, paymentKey, attemptID string, out domain.Outcome) error {
	for range 12 {
		e, p, err := load[domain.Payment](ctx, s.DB, paymentKey)
		if err != nil {
			return err
		}
		if !s.applyCharge(&p, attemptID, out) {
			return nil
		}
		records, err := s.paymentTransitionEntries(ctx, e, p)
		if err != nil {
			return err
		}
		if err = s.DB.Write(ctx, records...); !errors.Is(err, domain.ErrConflict) {
			if err == nil {
				s.logTransition(p)
			}
			return err
		}
	}
	return domain.ErrConflict
}

// applyCharge supplies the current clock and retry policy for a domain transition.
func (s *Service) applyCharge(p *domain.Payment, attemptID string, out domain.Outcome) bool {
	window := s.BorealReconciliationTimeout
	if window <= 0 {
		window = DefaultBorealReconciliationTimeout
	}
	return p.ApplyChargeOutcome(attemptID, out, s.now(), domain.ChargePolicy{
		GatewayCount: len(s.Gateways), ReconciliationTimeout: window, RetryDelay: backoff,
	})
}

func (s *Service) logTransition(p domain.Payment) {
	a := p.Attempts[len(p.Attempts)-1]
	log := s.log().With("payment_id", p.ID, "attempt_id", a.ID, "gateway", a.Gateway, "status", p.Status)
	if p.SubscriptionID != "" {
		log = log.With("subscription_id", p.SubscriptionID)
	}
	if p.Phase == domain.PhaseReview {
		log.Warn("pagamento_requer_conciliacao", "reason", p.Review.Reason, "review_opened_at", p.Review.OpenedAt)
		return
	}
	if p.Phase == domain.PhaseReady && len(s.Gateways) > 0 {
		log.Info("fallback_agendado", "next_gateway", s.Gateways[len(p.Attempts)%len(s.Gateways)].Name())
	}
	if p.Status == domain.Unknown && (p.Tries == 5 || len(p.Attempts) == 10) {
		log.Warn("pagamento_requer_atencao", "retry", p.Tries)
	}
	if !p.Due.IsZero() {
		log = log.With("next_retry_at", p.Due)
	}
	if p.Status == domain.Unknown {
		log.Warn("pagamento_aguardando_confirmacao")
	} else {
		log.Info("pagamento_atualizado")
	}
}

// safeReason uses a fixed set of log values so arbitrary provider text stays out of logs.
func safeReason(code string) string {
	switch code {
	case "", "gateway_timeout", "gateway_transport_error", "insufficient_funds", "stolen_card",
		"do_not_honor", "provider_rejected_request", "unavailable", "multiple_provider_charges":
		return code
	default:
		return "provider_response"
	}
}

// backoff spreads retries across workers and caps delays for recoverable failures.
func backoff(tries int) time.Duration {
	maxDelay := time.Second << min(max(tries, 1), 6)
	return maxDelay/2 + time.Duration(rand.Int64N(int64(maxDelay/2)))
}

// PublishOnce sends eligible work before postponing the next publication.
// A crash between the operations can resend the message, and consumers handle
// that delivery through conditional state transitions.
func (s *Service) PublishOnce(ctx context.Context) error {
	records, err := s.DB.Ready(ctx, s.now(), 32)
	if err != nil {
		return err
	}
	for _, record := range records {
		if err := s.Queue.Send(ctx, record.ID); err != nil {
			return err
		}
		s.log().Info("trabalho_publicado", "work_id", record.ID)
		if err := s.DB.Postpone(ctx, record, s.now().Add(20*time.Second)); err != nil && !errors.Is(err, domain.ErrConflict) {
			return err
		}
	}
	return nil
}

// Run supervises the publisher and a bounded pool of consumers so a slow
// gateway call occupies only one worker.
func (s *Service) Run(ctx context.Context, workers int) {
	var running sync.WaitGroup
	running.Add(1)
	go func() {
		defer running.Done()
		failures := 0
		for ctx.Err() == nil {
			if err := s.PublishOnce(ctx); err != nil {
				if ctx.Err() != nil {
					return
				}
				failures++
				delay := backoff(failures)
				s.log().Warn("publicacao_falhou", "error_type", fmt.Sprintf("%T", err), "next_retry_at", s.now().Add(delay))
				sleepUntil(ctx, delay)
				continue
			}
			failures = 0
			sleepUntil(ctx, 500*time.Millisecond)
		}
	}()
	for range workers {
		running.Add(1)
		go func() {
			defer running.Done()
			for ctx.Err() == nil {
				messages, err := s.Queue.Receive(ctx)
				if err != nil {
					if ctx.Err() == nil {
						s.log().Warn("leitura_fila_falhou", "error_type", fmt.Sprintf("%T", err))
					}
					sleepUntil(ctx, time.Second)
					continue
				}
				for _, m := range messages {
					s.handleDelivery(ctx, m)
				}
			}
		}()
	}
	running.Wait()
}

func (s *Service) handleDelivery(ctx context.Context, m port.Delivery) {
	// Give an in-flight delivery a bounded chance to persist its outcome during shutdown.
	work, cancel := context.WithTimeout(context.WithoutCancel(ctx), lease)
	defer cancel()
	if err := s.Process(work, m.ID); err != nil {
		s.log().Warn("trabalho_falhou", "work_id", m.ID, "error_type", fmt.Sprintf("%T", err))
		return
	}
	if err := s.Queue.Delete(work, m); err != nil {
		s.log().Warn("confirmacao_fila_falhou", "work_id", m.ID, "error_type", fmt.Sprintf("%T", err))
	}
}

func sleepUntil(ctx context.Context, wait time.Duration) {
	timer := time.NewTimer(wait)
	defer timer.Stop()
	select {
	case <-ctx.Done():
	case <-timer.C:
	}
}
