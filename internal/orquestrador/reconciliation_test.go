package orquestrador

import (
	"bytes"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"desafio/internal/orquestrador/adapter/httpapi"
	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// TestAtlasEstornoAmbiguoPreservaReservaSeRetentativaFalha distinguishes a later
// service-unavailable response from proof that the original refund failed.
func TestAtlasEstornoAmbiguoPreservaReservaSeRetentativaFalha(t *testing.T) {
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	calls := 0
	var gatewayRefundID string
	atlas := testGateway{name: "atlas",
		charge: func(string) domain.Outcome { return domain.Outcome{Kind: domain.Approved, Reference: "at_sale"} },
		refund: func(chargeID, refundID string, amount int64) domain.Outcome {
			calls++
			if calls == 1 {
				gatewayRefundID = refundID
			}
			if chargeID != "at_sale" || refundID != gatewayRefundID || amount != 500 {
				t.Fatalf("pedido de estorno mudou entre tentativas: %s %s %d", chargeID, refundID, amount)
			}
			switch calls {
			case 1:
				return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_timeout"}
			case 2:
				return domain.Outcome{Kind: domain.Unprocessed, Code: "unavailable"}
			default:
				return domain.Outcome{Kind: domain.Approved, Reference: "at_refund"}
			}
		},
	}
	s := Service{DB: newMemoryStore(), Now: func() time.Time { return now }, Gateways: []port.Gateway{atlas}}
	id, err := s.CreatePayment(t.Context(), "pagamento", request())
	if err != nil {
		t.Fatal(err)
	}
	process := func() {
		t.Helper()
		if err := s.Process(t.Context(), "p#"+id); err != nil {
			t.Fatal(err)
		}
	}
	process()
	refID, err := s.CreateRefund(t.Context(), id, "estorno", 500)
	if err != nil {
		t.Fatal(err)
	}
	process()
	now = now.Add(time.Minute)
	process()
	r, err := s.Refund(t.Context(), refID)
	if err != nil || r.Status != domain.Processing || !r.AwaitingConfirmation || r.Due.IsZero() {
		t.Fatalf("503 liberou a operação inconclusiva: %+v, %v", r, err)
	}
	if _, err := s.CreateRefund(t.Context(), id, "outro-estorno", 700); !errors.Is(err, domain.ErrBalance) {
		t.Fatalf("o saldo reservado foi liberado: %v", err)
	}

	now = now.Add(time.Minute)
	process()
	r, err = s.Refund(t.Context(), refID)
	if err != nil || r.Status != domain.Succeeded || r.AwaitingConfirmation {
		t.Fatalf("resposta conclusiva não encerrou o estorno: %+v, %v", r, err)
	}
	p, err := s.Payment(t.Context(), id)
	if err != nil || p.RefundedAmount != 500 || calls != 3 {
		t.Fatalf("total de estorno %d, chamadas %d, erro %v", p.RefundedAmount, calls, err)
	}
}

func TestAtlasEstornoEsgotadoFicaEmConciliacao(t *testing.T) {
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	calls := 0
	atlas := testGateway{name: "atlas", refund: func(_, _ string, _ int64) domain.Outcome {
		calls++
		return domain.Outcome{Kind: domain.Unprocessed, Code: "unavailable"}
	}}
	s := Service{DB: newMemoryStore(), Now: func() time.Time { return now }, Gateways: []port.Gateway{atlas}}
	p := newPayment("pay_qa", request(), now)
	p.Status, p.Phase, p.Due = domain.Captured, "", time.Time{}
	p.Attempts = []domain.Attempt{{ID: p.ID + ":1", Gateway: atlas.Name(), Status: domain.Captured, Reference: "at_sale"}}
	ref := domain.Refund{ID: "ref_qa", Amount: 500, Status: domain.Processing, Phase: domain.PhaseSent, Tries: maxRefundAttempts - 1, Due: now}
	p.Refunds = []domain.Refund{ref}
	key := "p#" + p.ID
	if err := s.DB.Write(t.Context(), entry(key, 0, p, p.NextDue())); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Process(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		now = now.Add(time.Minute)
	}
	got, err := s.Payment(t.Context(), p.ID)
	if err != nil {
		t.Fatal(err)
	}
	r := got.Refunds[0]
	if calls != 1 || r.Phase != domain.PhaseReview || r.Status != domain.Processing || !r.AwaitingConfirmation || !r.Due.IsZero() {
		t.Fatalf("chamadas=%d, estorno=%+v", calls, r)
	}
}

// TestBorealQuedaAntesDoEnvioAbreUmaPendenciaAposPrazo recovers a persisted
// attempt, stops empty lookups at the deadline, and accepts later confirmation.
func TestBorealQuedaAntesDoEnvioAbreUmaPendenciaAposPrazo(t *testing.T) {
	var logs bytes.Buffer
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	const window = 20 * time.Second
	db := newMemoryStore()
	p := newPayment("pay_boreal_interrompido", request(), now)
	p.Phase, p.Tries, p.Due = domain.PhaseSent, 1, now.Add(lease)
	p.ReconcileSince = now
	attemptID := p.ID + ":2"
	p.Attempts = []domain.Attempt{
		{ID: p.ID + ":1", Gateway: "atlas", Status: domain.Declined},
		{ID: attemptID, Gateway: "boreal", Status: domain.Processing},
	}
	key := "p#" + p.ID
	if err := db.Write(t.Context(), entry(key, 0, p, p.Due)); err != nil {
		t.Fatal(err)
	}
	queries := 0
	boreal := testGateway{name: "boreal", query: func(id string) domain.Outcome {
		queries++
		if id != attemptID {
			t.Fatalf("a consulta mudou a identidade da tentativa: %s", id)
		}
		return domain.Outcome{Kind: domain.Absent}
	}, charge: func(string) domain.Outcome {
		t.Fatal("não pode reenviar a cobrança do Boreal")
		return domain.Outcome{}
	}}
	service := func() *Service {
		return &Service{DB: db, Now: func() time.Time { return now }, BorealReconciliationTimeout: window,
			Gateways: []port.Gateway{testGateway{name: "atlas"}, boreal}, Log: slog.New(slog.NewJSONHandler(&logs, nil))}
	}
	s := service()
	now = now.Add(lease)
	if err := s.Process(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	pendingPayment, err := s.Payment(t.Context(), p.ID)
	if err != nil || pendingPayment.Status != domain.Unknown || pendingPayment.Review != nil {
		t.Fatalf("antes do prazo: %+v, %v", pendingPayment, err)
	}

	now = p.ReconcileSince.Add(window)
	s = service() // Recover the reconciliation deadline from persisted state.
	if err := s.Process(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	for range 3 {
		now = now.Add(time.Minute)
		if err := s.Process(t.Context(), key); err != nil {
			t.Fatal(err)
		}
	}
	got, err := s.Payment(t.Context(), p.ID)
	if err != nil || got.Status != domain.Unknown || got.Review == nil || got.Review.AttemptID != attemptID ||
		!got.Review.OpenedAt.Equal(p.ReconcileSince.Add(window)) || !got.Due.IsZero() || queries != 2 {
		t.Fatalf("depois do prazo: %+v, consultas=%d, erro=%v", got, queries, err)
	}
	if strings.Count(logs.String(), "pagamento_requer_conciliacao") != 1 {
		t.Fatalf("alerta deveria sair uma vez: %s", logs.String())
	}

	rec := httptest.NewRecorder()
	httpapi.HTTP{Service: s, Now: s.Now}.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/payments/"+p.ID, nil))
	if rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "Seu pagamento ainda está em andamento") {
		t.Fatalf("resposta ao cliente: HTTP %d %s", rec.Code, rec.Body)
	}
	event := port.Event{ID: "evt_confirmado", Type: "charge.succeeded", ChargeID: "bo_sale", AttemptID: attemptID}
	if err := s.ApplyEvent(t.Context(), "boreal", event); err != nil {
		t.Fatal(err)
	}
	got, err = s.Payment(t.Context(), p.ID)
	if err != nil || got.Status != domain.Captured || got.Review == nil || !got.Review.ResolvedAt.Equal(now) {
		t.Fatalf("confirmação posterior não encerrou a pendência: %+v, %v", got, err)
	}
}

func TestBorealConsultaMesmoSeTimeoutUltrapassarPrazo(t *testing.T) {
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	queries := 0
	boreal := testGateway{name: "boreal",
		charge: func(string) domain.Outcome {
			now = now.Add(5 * time.Second)
			return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_timeout"}
		},
		query: func(string) domain.Outcome {
			queries++
			return domain.Outcome{Kind: domain.Approved, Reference: "bo_encontrado"}
		},
	}
	s := Service{DB: newMemoryStore(), Now: func() time.Time { return now }, Gateways: []port.Gateway{boreal},
		BorealReconciliationTimeout: time.Second}
	id, err := s.CreatePayment(t.Context(), "prazo-curto", request())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := s.Process(t.Context(), "p#"+id); err != nil {
			t.Fatal(err)
		}
	}
	p, err := s.Payment(t.Context(), id)
	if err != nil || p.Status != domain.Captured || p.Review != nil || queries != 1 {
		t.Fatalf("consultas=%d, pagamento=%+v, erro=%v", queries, p, err)
	}
}
