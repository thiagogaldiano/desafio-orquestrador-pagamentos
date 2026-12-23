package orquestrador

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

type failingReviewWakeStore struct {
	port.Store
}

func (s failingReviewWakeStore) Write(ctx context.Context, records ...port.Entry) error {
	for _, record := range records {
		if strings.HasPrefix(record.ID, "s#") {
			return errors.New("falha temporária na gravação da assinatura")
		}
	}
	return s.Store.Write(ctx, records...)
}

// TestAssinaturaSuspendeAgendaEmConciliacaoERetomaComWebhook checks that delayed
// deliveries leave a paused cycle unchanged and that a failed wakeup leaves
// the payment available for the webhook to retry.
func TestAssinaturaSuspendeAgendaEmConciliacaoERetomaComWebhook(t *testing.T) {
	ctx := t.Context()
	start := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	now := start
	db := newMemoryStore()
	charges, queries := 0, 0
	boreal := testGateway{name: "boreal", charge: func(string) domain.Outcome {
		charges++
		return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_timeout"}
	}, query: func(string) domain.Outcome {
		queries++
		return domain.Outcome{Kind: domain.Absent}
	}}
	s := Service{DB: db, Now: func() time.Time { return now }, Gateways: []port.Gateway{boreal},
		BorealReconciliationTimeout: time.Second}
	id, err := s.CreateSubscription(ctx, "assinatura-conciliacao", request(), 30)
	if err != nil {
		t.Fatal(err)
	}
	subKey := "s#" + id
	process := func(id string) {
		t.Helper()
		if err := s.Process(ctx, id); err != nil {
			t.Fatal(err)
		}
	}
	process(subKey)
	sub, err := s.Subscription(ctx, id)
	if err != nil || len(sub.PaymentIDs) != 1 {
		t.Fatalf("ciclo inicial: %+v %v", sub, err)
	}
	payID := sub.CurrentPaymentID
	process("p#" + payID)
	now = now.Add(time.Second)
	process("p#" + payID)
	e, sub, err := load[domain.Subscription](ctx, db, subKey)
	if err != nil || !sub.WaitingForReview || !sub.Due.IsZero() || sub.CurrentPaymentID != payID {
		t.Fatalf("assinatura em conciliação: %+v %v", sub, err)
	}
	for range 6 {
		now = now.Add(4 * time.Second)
		process(subKey) // Delayed duplicate deliveries must be harmless.
	}
	after, err := db.Get(ctx, subKey)
	if err != nil || after.Version != e.Version || charges != 1 || queries != 1 {
		t.Fatalf("versões %d e %d, cobranças %d, consultas %d, erro %v", e.Version, after.Version, charges, queries, err)
	}
	jobs, err := db.Ready(ctx, now, 32)
	if err != nil || len(jobs) != 0 {
		t.Fatalf("a conciliação ainda gera trabalho: %+v %v", jobs, err)
	}

	event := port.Event{ID: "evt_revisao", Type: "charge.succeeded", ChargeID: "bo_revisao", AttemptID: payID + ":1"}
	s.DB = failingReviewWakeStore{Store: db}
	if err := s.ApplyEvent(ctx, "boreal", event); err == nil {
		t.Fatal("a confirmação deveria aguardar a gravação da reativação")
	}
	p, err := s.Payment(ctx, payID)
	if err != nil || p.Status != domain.Unknown || !p.ReviewOpen() {
		t.Fatalf("resultado da cobrança gravado sem reativar a assinatura: %+v %v", p, err)
	}
	s.DB = db
	for range 2 {
		if err := s.ApplyEvent(ctx, "boreal", event); err != nil {
			t.Fatal(err)
		}
	}
	after, sub, err = load[domain.Subscription](ctx, db, subKey)
	if err != nil || sub.WaitingForReview || !sub.Due.Equal(now) || after.Version != e.Version+1 {
		t.Fatalf("reativação da assinatura: %+v versão=%d, erro=%v", sub, after.Version, err)
	}
	process(subKey)
	process(subKey)
	sub, err = s.Subscription(ctx, id)
	if err != nil || sub.CurrentPaymentID != "" || len(sub.PaymentIDs) != 1 || !sub.NextChargeAt.Equal(start.AddDate(0, 0, 30)) {
		t.Fatalf("próximo ciclo após aprovação: %+v %v", sub, err)
	}
}

// TestAssinaturaExistenteVinculaPagamentoParaRetomarConciliacao covers cycles
// stored before payments had a reference back to their subscription.
func TestAssinaturaExistenteVinculaPagamentoParaRetomarConciliacao(t *testing.T) {
	ctx := t.Context()
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	db := newMemoryStore()
	s := Service{DB: db, Now: func() time.Time { return now }, Gateways: []port.Gateway{testGateway{name: "boreal"}}}
	p := newPayment("pay_legado_review", request(), now)
	p.Phase, p.Status, p.Due = domain.PhaseReview, domain.Unknown, time.Time{}
	p.Attempts = []domain.Attempt{{ID: p.ID + ":1", Gateway: "boreal", Status: domain.Unknown}}
	p.Review = &domain.PaymentReview{AttemptID: p.Attempts[0].ID, OpenedAt: now.Add(-time.Minute)}
	sub := domain.Subscription{ID: "sub_legado_review", Status: domain.Active, Input: request(), IntervalDays: 30,
		CycleDue: now, NextChargeAt: now, Due: now, CurrentPaymentID: p.ID, PaymentIDs: []string{p.ID}}
	subKey, payKey := "s#"+sub.ID, "p#"+p.ID
	if err := db.Write(ctx, subscriptionEntry(sub, 0), entry(payKey, 0, p, p.Due)); err != nil {
		t.Fatal(err)
	}
	if err := s.Process(ctx, subKey); err != nil {
		t.Fatal(err)
	}
	p, err := s.Payment(ctx, p.ID)
	if err != nil || p.SubscriptionID != sub.ID {
		t.Fatalf("vínculo anterior à entrega: %+v %v", p, err)
	}
	event := domain.Outcome{Kind: domain.Rejected, Code: "stolen_card", Reference: "bo_legado"}
	if err := s.finishPayment(ctx, payKey, p.Attempts[0].ID, event); err != nil {
		t.Fatal(err)
	}
	if err := s.Process(ctx, subKey); err != nil {
		t.Fatal(err)
	}
	sub, err = s.Subscription(ctx, sub.ID)
	if err != nil || sub.Status != domain.PastDue || sub.WaitingForReview || !sub.Due.IsZero() || len(sub.PaymentIDs) != 1 {
		t.Fatalf("assinatura com recusa conclusiva: %+v %v", sub, err)
	}
}
