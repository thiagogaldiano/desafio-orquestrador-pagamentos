package orquestrador

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"testing"
	"time"

	"desafio/internal/orquestrador/domain"
)

// TestFluxoCompletoComSimulador exercises the deployed API and checks the
// simulator's ledger by attempt ID to detect duplicate financial effects.
func TestFluxoCompletoComSimulador(t *testing.T) {
	base := os.Getenv("TEST_API_URL")
	simulator := os.Getenv("TEST_SIMULATOR_URL")
	if base == "" || simulator == "" {
		t.Skip("defina TEST_API_URL e TEST_SIMULATOR_URL")
	}
	client := &http.Client{Timeout: 5 * time.Second}
	call := func(method, path, key string, input, out any, want int) {
		t.Helper()
		var raw []byte
		if input != nil {
			raw, _ = json.Marshal(input)
		}
		req, err := http.NewRequestWithContext(t.Context(), method, path, bytes.NewReader(raw))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Idempotency-Key", key)
		res, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer res.Body.Close()
		if res.StatusCode != want {
			t.Fatalf("%s %s HTTP %d, esperado %d", method, path, res.StatusCode, want)
		}
		if out != nil {
			if err = json.NewDecoder(res.Body).Decode(out); err != nil {
				t.Fatal(err)
			}
		}
	}
	type response struct {
		ID, Status, Message string
		Attempts            []domain.Attempt
		RefundedAmount      int64
	}
	poll := func(path string, done func(response) bool) response {
		t.Helper()
		deadline := time.Now().Add(24 * time.Second)
		var state response
		for time.Now().Before(deadline) {
			state = response{}
			call(http.MethodGet, base+path, "", nil, &state, http.StatusOK)
			if done(state) {
				return state
			}
			time.Sleep(120 * time.Millisecond)
		}
		t.Fatalf("%s, último estado: %+v", path, state)
		return state
	}
	for _, tt := range []struct {
		token    string
		outcome  string
		gateways int
		charges  int
	}{
		{"tok_atlas_fora", domain.Captured, 2, 1},
		{"tok_timeout_boreal", domain.Captured, 2, 1},
		{"tok_timeout_cobrou", domain.Captured, 1, 1},
		{"tok_timeout_sem_cobranca", domain.Captured, 1, 1},
		{"tok_sem_saldo", domain.Declined, 1, 0},
		{"tok_webhook_antes", domain.Captured, 1, 1},
		{"tok_so_webhook", domain.Captured, 1, 1},
	} {
		t.Run(tt.token, func(t *testing.T) {
			var created response
			in := request()
			in.CardToken = tt.token
			call(http.MethodPost, base+"/v1/payments", newID("key"), in, &created, http.StatusAccepted)
			if created.Status != domain.Processing {
				t.Fatal(created)
			}
			path := "/v1/payments/" + created.ID
			sawUnknown := false
			done := poll(path, func(r response) bool {
				if r.Status == domain.Unknown {
					sawUnknown = true
				}
				return r.Status == tt.outcome
			})
			if tt.token == "tok_timeout_boreal" && !sawUnknown {
				t.Fatal("timeout do Boreal sem estado UNKNOWN")
			}
			if len(done.Attempts) != tt.gateways || done.Message != "" {
				t.Fatalf("%+v", done)
			}
			var backend []struct {
				AttemptID string
				Status    string
			}
			call(http.MethodGet, simulator+"/_admin/charges", "", nil, &backend, http.StatusOK)
			count := 0
			for _, c := range backend {
				for _, a := range done.Attempts {
					if c.AttemptID == a.ID && c.Status == "succeeded" {
						count++
					}
				}
			}
			if count != tt.charges {
				t.Fatalf("%s teve %d cobranças", tt.token, count)
			}
			if tt.token == "tok_webhook_antes" {
				var ref response
				call(http.MethodPost, base+path+"/refunds", newID("key"), map[string]int{"amount": 500}, &ref, http.StatusAccepted)
				poll("/v1/refunds/"+ref.ID, func(r response) bool { return r.Status == domain.Succeeded })
				call(http.MethodPost, simulator+"/_admin/refunds", "", map[string]any{"chargeId": done.Attempts[0].Reference, "amount": 200}, nil, http.StatusOK)
				r := poll(path, func(r response) bool { return r.RefundedAmount >= 700 })
				if r.RefundedAmount != 700 || r.Status != domain.Partial {
					t.Fatal(fmt.Sprintf("%+v", r))
				}
			}
		})
	}
}
