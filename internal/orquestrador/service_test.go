package orquestrador

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"desafio/internal/orquestrador/adapter/httpapi"
	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

type memoryStore struct {
	mu   sync.Mutex
	rows map[string]port.Entry
}

func newMemoryStore() *memoryStore { return &memoryStore{rows: make(map[string]port.Entry)} }

func (db *memoryStore) Get(_ context.Context, id string) (port.Entry, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	e, ok := db.rows[id]
	if !ok {
		return port.Entry{}, domain.ErrMissing
	}
	return e, nil
}

func (db *memoryStore) Write(_ context.Context, entries ...port.Entry) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	for _, e := range entries {
		if db.rows[e.ID].Version != e.Version {
			return domain.ErrConflict
		}
	}
	for _, e := range entries {
		e.Version++
		db.rows[e.ID] = e
	}
	return nil
}

func (db *memoryStore) Ready(_ context.Context, now time.Time, _ int32) ([]port.Entry, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	var out []port.Entry
	for _, e := range db.rows {
		if !e.Due.IsZero() && !e.Due.After(now) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (db *memoryStore) Renewals(_ context.Context, now time.Time) ([]port.Entry, error) {
	db.mu.Lock()
	defer db.mu.Unlock()
	var out []port.Entry
	for _, e := range db.rows {
		if !e.Renewal.IsZero() && !e.Renewal.After(now) {
			out = append(out, e)
		}
	}
	return out, nil
}

func (db *memoryStore) Postpone(_ context.Context, e port.Entry, until time.Time) error {
	db.mu.Lock()
	defer db.mu.Unlock()
	row := db.rows[e.ID]
	if e.Version != row.Version {
		return domain.ErrConflict
	}
	row.Due = until
	db.rows[e.ID] = row
	return nil
}

type testGateway struct {
	name   string
	charge func(string) domain.Outcome
	query  func(string) domain.Outcome
	refund func(string, string, int64) domain.Outcome
}

func (g testGateway) ReplaySafe() bool { return g.name == "atlas" }

func (g testGateway) Name() string { return g.name }
func (g testGateway) Charge(_ context.Context, _ domain.Request, id string) domain.Outcome {
	return g.charge(id)
}
func (g testGateway) Query(_ context.Context, id string) domain.Outcome { return g.query(id) }
func (g testGateway) Refund(_ context.Context, reference, id string, amount int64) domain.Outcome {
	return g.refund(reference, id, amount)
}

func request() domain.Request {
	return domain.Request{Amount: 1050, Currency: "USD", CardToken: "card-secret", CustomerRef: "customer-secret"}
}

func TestAvisoDeEsperaEmPagamentoQueAindaNaoSaiuDaFila(t *testing.T) {
	for _, tc := range []struct {
		name       string
		configured time.Duration
		threshold  time.Duration
	}{
		{name: "default threshold", threshold: 10 * time.Second},
		{name: "custom threshold", configured: 14 * time.Second, threshold: 14 * time.Second},
	} {
		t.Run(tc.name, func(t *testing.T) {
			start := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
			now := start
			clock := func() time.Time { return now }
			s := Service{DB: newMemoryStore(), Now: clock}
			id, err := s.CreatePayment(t.Context(), "waiting-payment", request())
			if err != nil {
				t.Fatal(err)
			}
			handler := httpapi.HTTP{Service: &s, Now: clock, PaymentWaitMessageAfter: tc.configured}.Handler()
			for _, check := range []struct {
				elapsed time.Duration
				message bool
			}{
				{tc.threshold - time.Millisecond, false},
				{tc.threshold, true},
			} {
				now = start.Add(check.elapsed)
				sameID, err := s.CreatePayment(t.Context(), "waiting-payment", request())
				if err != nil || sameID != id {
					t.Fatalf("idempotent replay: %s %v", sameID, err)
				}
				rec := httptest.NewRecorder()
				handler.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil))
				var body struct {
					Status  string
					Message string
				}
				if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
					t.Fatal(err)
				}
				if rec.Code != http.StatusOK || body.Status != domain.Processing || (body.Message != "") != check.message {
					t.Fatalf("after %s: HTTP %d %s", check.elapsed, rec.Code, rec.Body)
				}
			}
		})
	}
}

func TestTimeoutConsultaSemFallbackEAvisoSegueTempoDeEspera(t *testing.T) {
	db := newMemoryStore()
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	var logs bytes.Buffer
	var originalID string
	s := Service{DB: db, Now: func() time.Time { return now }, Log: slog.New(slog.NewJSONHandler(&logs, nil)),
		Gateways: []port.Gateway{testGateway{name: "atlas", charge: func(id string) domain.Outcome {
			originalID = id
			return domain.Outcome{Kind: domain.Uncertain}
		}, query: func(id string) domain.Outcome {
			if id != originalID {
				t.Fatal("mudou o identificador da tentativa")
			}
			return domain.Outcome{Kind: domain.Approved, Reference: "at_123"}
		}}, testGateway{name: "boreal", charge: func(string) domain.Outcome { t.Fatal("fallback indevido"); return domain.Outcome{} }}},
	}
	id, err := s.CreatePayment(t.Context(), "idempotency-secret", request())
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Process(t.Context(), "p#"+id); err != nil {
		t.Fatal(err)
	}
	h := httpapi.HTTP{Service: &s, Now: s.Now}.Handler()
	check := func(status string, message bool) {
		t.Helper()
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/v1/payments/"+id, nil))
		var body map[string]any
		if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil {
			t.Fatal(err)
		}
		_, has := body["message"]
		if body["status"] != status || has != message {
			t.Fatalf("%s", rec.Body)
		}
	}
	check(domain.Unknown, false)
	now = now.Add(10 * time.Second)
	check(domain.Unknown, true)
	if err = s.Process(t.Context(), "p#"+id); err != nil {
		t.Fatal(err)
	}
	check(domain.Captured, false)
	for _, want := range []string{id, "pagamento_aguardando_confirmacao", "reconciliacao_iniciada"} {
		if !strings.Contains(logs.String(), want) {
			t.Fatalf("log sem %s", want)
		}
	}
	for _, secret := range []string{"idempotency-secret", "card-secret", "customer-secret"} {
		if strings.Contains(logs.String(), secret) {
			t.Fatalf("log contém segredo")
		}
	}
}

func TestWebhookAntecipadoERespostaDeEstornoContamUmaVez(t *testing.T) {
	s := Service{DB: newMemoryStore()}
	var originalAttempt string
	s.Gateways = []port.Gateway{testGateway{name: "atlas", charge: func(attempt string) domain.Outcome {
		originalAttempt = attempt
		err := s.ApplyEvent(t.Context(), "atlas", port.Event{ID: "evt_1", Type: "charge.succeeded", ChargeID: "at_1", AttemptID: attempt})
		if err != nil {
			t.Fatal(err)
		}
		return domain.Outcome{Kind: domain.Uncertain}
	}, refund: func(_ string, _ string, amount int64) domain.Outcome {
		event := port.Event{ID: "evt_2", Type: "refund.succeeded", ChargeID: "at_1", AttemptID: originalAttempt, RefundID: "at_re_1", RefundAmount: amount}
		for range 2 {
			if err := s.ApplyEvent(t.Context(), "atlas", event); err != nil {
				t.Fatal(err)
			}
		}
		return domain.Outcome{Kind: domain.Approved, Reference: "at_re_1"}
	}}}
	id, err := s.CreatePayment(t.Context(), "key", request())
	if err != nil {
		t.Fatal(err)
	}
	key := "p#" + id
	if err = s.Process(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	p, err := s.Payment(t.Context(), id)
	if err != nil || p.Status != domain.Captured {
		t.Fatalf("%+v %v", p, err)
	}
	ref, err := s.CreateRefund(t.Context(), id, "refund-key", 500)
	if err != nil {
		t.Fatal(err)
	}
	if err = s.Process(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	p, err = s.Payment(t.Context(), id)
	if err != nil || p.RefundedAmount != 500 || p.Status != domain.Partial {
		t.Fatalf("%+v %v", p, err)
	}
	r, err := s.Refund(t.Context(), ref)
	if err != nil || r.Status != domain.Succeeded {
		t.Fatalf("%+v %v", r, err)
	}
}

func TestRotaInternaSoExisteQuandoHabilitada(t *testing.T) {
	s := &Service{DB: newMemoryStore()}
	for _, tc := range []struct {
		enabled bool
		status  int
	}{{false, http.StatusNotFound}, {true, http.StatusAccepted}} {
		handler := httpapi.HTTP{Service: s, EnableRenewals: tc.enabled}.Handler()
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/internal/run-renewals",
			strings.NewReader(`{"now":"2027-01-15T12:00:00Z"}`)))
		if rec.Code != tc.status {
			t.Fatalf("habilitada=%v, HTTP %d", tc.enabled, rec.Code)
		}
	}
}
