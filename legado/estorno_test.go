package legado

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
)

type memory struct {
	payment   Payment
	processed map[string]bool
}

func (m *memory) GetPayment(context.Context, string) (Payment, error) { return m.payment, nil }
func (m *memory) SavePayment(_ context.Context, p Payment) error      { m.payment = p; return nil }
func (m *memory) MarkProcessed(_ context.Context, id string) (bool, error) {
	if m.processed[id] {
		return false, nil
	}
	m.processed[id] = true
	return true, nil
}

func TestEstornoTotal(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("transactionid") != "bo_1" || r.FormValue("amount") != "10.00" {
			t.Errorf("pedido inesperado: %v", r.Form)
		}
		_, _ = w.Write([]byte("response=1&responsetext=SUCCESS&transactionid=bo_re_2"))
	}))
	defer gateway.Close()

	store := &memory{processed: map[string]bool{}, payment: Payment{
		ID: "pay_1", Captured: 1000,
		Attempts: []Attempt{{Ordinal: 1, Kind: "SALE", Status: "CAPTURED", ProviderReference: "bo_1", Amount: 1000}},
	}}
	w := &Worker{Store: store, GatewayURL: gateway.URL}
	if err := w.handle(context.Background(), Message{Body: `{"id":"cmd_1","paymentId":"pay_1","amount":10.00}`}); err != nil {
		t.Fatal(err)
	}
	if store.payment.Refunded != 1000 {
		t.Fatalf("estornado %d", store.payment.Refunded)
	}
}

func TestSegundoEstornoUsaReferenciaDaVenda(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.FormValue("transactionid") != "bo_sale" {
			t.Errorf("referência enviada = %q, esperado bo_sale", r.FormValue("transactionid"))
		}
		_, _ = w.Write([]byte("response=1&transactionid=bo_re_2"))
	}))
	defer gateway.Close()
	store := &memory{processed: map[string]bool{}, payment: Payment{
		ID: "pay_1", Captured: 1000, Refunded: 300,
		Attempts: []Attempt{
			{Ordinal: 1, Kind: "SALE", Status: "CAPTURED", ProviderReference: "bo_sale"},
			{Ordinal: 2, Kind: "REFUND", Status: "CAPTURED", ProviderReference: "bo_re_1"},
		},
	}}
	w := &Worker{Store: store, GatewayURL: gateway.URL}
	if err := w.handle(context.Background(), Message{Body: `{"id":"cmd_2","paymentId":"pay_1","amount":2}`}); err != nil {
		t.Fatal(err)
	}
}

func TestRespostaTresNaoAtualizaEstorno(t *testing.T) {
	gateway := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("response=3&response_code=300&responsetext=Transaction+not+found"))
	}))
	defer gateway.Close()
	store := &memory{processed: map[string]bool{}, payment: Payment{
		ID: "pay_1", Captured: 1000, Refunded: 300,
		Attempts: []Attempt{{Ordinal: 1, Kind: "SALE", Status: "CAPTURED", ProviderReference: "bo_sale"}},
	}}
	w := &Worker{Store: store, GatewayURL: gateway.URL}
	if err := w.handle(context.Background(), Message{Body: `{"id":"cmd_3","paymentId":"pay_1","amount":2}`}); err == nil {
		t.Fatal("esperava erro de gateway")
	}
	if store.payment.Refunded != 300 || len(store.payment.Attempts) != 1 {
		t.Fatal("resposta falha alterou o saldo ou o histórico")
	}
}
