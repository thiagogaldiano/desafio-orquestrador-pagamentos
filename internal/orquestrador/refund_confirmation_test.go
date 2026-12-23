package orquestrador

import (
	"errors"
	"testing"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

func TestConciliacaoFechaEstornoConfirmadoSemSomarDuasVezes(t *testing.T) {
	testRefundReconciliation(t, newMemoryStore())
}

// testRefundReconciliation verifies that a late webhook and an audited link
// can release the reservation while counting the credit exactly once.
func testRefundReconciliation(t *testing.T, db port.Store) {
	t.Helper()
	ctx := t.Context()
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	calls := 0
	atlas := testGateway{name: "atlas", charge: func(string) domain.Outcome {
		return domain.Outcome{Kind: domain.Approved, Reference: "at_qa_sale"}
	}, refund: func(_, _ string, _ int64) domain.Outcome {
		calls++
		if calls == 1 {
			return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_timeout"}
		}
		return domain.Outcome{Kind: domain.Unprocessed, Code: "unavailable"}
	}}
	s := Service{DB: db, Gateways: []port.Gateway{atlas}, Now: func() time.Time { return now }}
	id, err := s.CreatePayment(ctx, newID("qa-payment"), request())
	if err != nil {
		t.Fatal(err)
	}
	process := func() {
		t.Helper()
		if err := s.Process(ctx, "p#"+id); err != nil {
			t.Fatal(err)
		}
		now = now.Add(2 * time.Minute)
	}
	process()
	refID, err := s.CreateRefund(ctx, id, "estorno-qa", 500)
	if err != nil {
		t.Fatal(err)
	}
	for range maxRefundAttempts {
		process()
	}
	r, err := s.Refund(ctx, refID)
	if err != nil || r.Phase != domain.PhaseReview {
		t.Fatalf("esperava estorno em conciliação: %+v %v", r, err)
	}
	event := port.Event{ID: newID("evt"), Type: "refund.succeeded", ChargeID: "at_qa_sale",
		AttemptID: id + ":1", RefundID: "at_qa_refund", RefundAmount: 500}
	for range 2 {
		if err := s.ApplyEvent(ctx, atlas.Name(), event); err != nil {
			t.Fatal(err)
		}
	}
	r, err = s.Refund(ctx, refID)
	if err != nil || r.Status != domain.Processing || r.Phase != domain.PhaseReview || r.Reference != "" {
		t.Fatalf("o webhook de mesmo valor não comprova o vínculo: %+v %v", r, err)
	}
	if _, err := s.CreateRefund(ctx, id, "restante", 550); !errors.Is(err, domain.ErrBalance) {
		t.Fatalf("a reserva precisa ser mantida antes da conciliação: %v", err)
	}
	if _, err := s.ReconcileRefund(ctx, refID, "referencia-inexistente", "operador.qa", "caso-321"); err == nil {
		t.Fatal("foi aceita uma referência ainda não confirmada")
	}
	for _, operator := range []string{"operador.qa", "repeticao.qa"} {
		r, err = s.ReconcileRefund(ctx, refID, event.RefundID, operator, "caso-321")
		if err != nil || r.Status != domain.Succeeded || r.AwaitingConfirmation || r.Reference != event.RefundID {
			t.Fatalf("conciliação falhou: %+v %v", r, err)
		}
	}
	_, audit, err := load[refundConfirmation](ctx, db, "refund-reference#atlas#"+event.RefundID)
	if err != nil || audit.RefundID != refID || audit.PaymentID != id || audit.Operator != "operador.qa" ||
		audit.Evidence != "caso-321" || audit.Source != "manual_review" || audit.RecordedAt.IsZero() {
		t.Fatalf("auditoria incorreta: %+v %v", audit, err)
	}

	p, err := s.Payment(ctx, id)
	if err != nil || p.RefundedAmount != 500 || calls != maxRefundAttempts {
		t.Fatalf("conciliação não deve chamar o gateway ou somar novamente o estorno: %+v %v chamadas=%d", p, err, calls)
	}
	if _, err := s.CreateRefund(ctx, id, "restante", 550); err != nil {
		t.Fatalf("deveria poder reservar os 550 restantes: %v", err)
	}
}

func TestUmaReferenciaSoFechaUmPedidoDeEstorno(t *testing.T) {
	testUniqueRefundConfirmation(t, newMemoryStore())
}

// testUniqueRefundConfirmation races two requests for one provider reference
// to exercise the conditional uniqueness check.
func testUniqueRefundConfirmation(t *testing.T, db port.Store) {
	t.Helper()
	ctx := t.Context()
	s := Service{DB: db}
	p := newPayment(newID("pay"), request(), s.now())
	p.Phase, p.Status, p.Due = "", domain.Captured, time.Time{}
	p.Attempts = []domain.Attempt{{ID: p.ID + ":1", Gateway: "atlas", Status: domain.Captured, Reference: "at_qa_concurrent_sale"}}
	ids := []string{newID("ref"), newID("ref")}
	for _, id := range ids {
		p.Refunds = append(p.Refunds, domain.Refund{ID: id, Amount: 500, Status: domain.Processing, Phase: domain.PhaseReview, AwaitingConfirmation: true})
	}
	if err := db.Write(ctx, entry("p#"+p.ID, 0, p, p.Due),
		entry("r#"+ids[0], 0, p.ID, time.Time{}), entry("r#"+ids[1], 0, p.ID, time.Time{})); err != nil {
		t.Fatal(err)
	}
	ref := newID("at_ref")
	if err := s.ApplyEvent(ctx, "atlas", port.Event{
		ID: newID("evt"), Type: "refund.succeeded", ChargeID: p.Attempts[0].Reference, AttemptID: p.Attempts[0].ID,
		RefundID: ref, RefundAmount: 500,
	}); err != nil {
		t.Fatal(err)
	}
	results := make(chan error, 2)
	for _, id := range ids {
		go func() {
			_, err := s.ReconcileRefund(ctx, id, ref, "operador.qa", "caso-322")
			results <- err
		}()
	}
	var successes int
	for range ids {
		err := <-results
		if err == nil {
			successes++
		} else if !errors.Is(err, domain.ErrConflict) {
			t.Fatal(err)
		}
	}
	p, err := s.Payment(ctx, p.ID)
	if err != nil || successes != 1 || p.RefundedAmount != 500 {
		t.Fatalf("vínculo deveria ser único: sucessos=%d pagamento=%+v erro=%v", successes, p, err)
	}
}
