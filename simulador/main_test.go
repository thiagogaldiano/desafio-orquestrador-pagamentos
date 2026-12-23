package main

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"
)

type received struct {
	event     map[string]any
	signature string
	body      string
}

func start(t *testing.T) (*simulator, string, chan received) {
	t.Helper()
	hooks := make(chan received, 50)
	sink := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var e map[string]any
		_ = json.Unmarshal(raw, &e)
		hooks <- received{e, r.Header.Get("Atlas-Signature") + r.Header.Get("X-Boreal-Signature"), string(raw)}
	}))
	t.Cleanup(sink.Close)
	s := newSimulator()
	s.atlasHook.url, s.borealHook.url = sink.URL, sink.URL
	s.hang, s.settle, s.early, s.retryBase = time.Second, 20*time.Millisecond, 100*time.Millisecond, time.Millisecond
	srv := httptest.NewServer(s.handler())
	t.Cleanup(srv.Close)
	return s, srv.URL, hooks
}

func atlas(t *testing.T, base, path, key, body string) (int, map[string]any, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "POST", base+path, strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer atlas_test_key")
	req.Header.Set("Idempotency-Key", key)
	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(res.Body).Decode(&out)
	return res.StatusCode, out, nil
}

func sale(token string) string {
	return `{"amount":1050,"currency":"USD","card_token":"` + token + `","metadata":{"attempt_id":"att_1"}}`
}

func boreal(t *testing.T, base, path string, v url.Values) (url.Values, error) {
	t.Helper()
	v.Set("security_key", "boreal_test_key")
	c := http.Client{Timeout: 300 * time.Millisecond}
	res, err := c.PostForm(base+path, v)
	if err != nil {
		return nil, err
	}
	defer res.Body.Close()
	raw, _ := io.ReadAll(res.Body)
	out, _ := url.ParseQuery(string(raw))
	return out, nil
}

func count(s *simulator) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.charges)
}

func TestAtlasStatusByCard(t *testing.T) {
	_, base, _ := start(t)
	for token, want := range map[string]int{"tok_ok": 200, "tok_roubado": 402, "tok_sem_saldo": 402,
		"tok_recusa_atlas": 402, "tok_recusa_geral": 402, "tok_atlas_fora": 503, "tok_so_webhook": 202, "tok_webhook_antes": 200} {
		if got, _, err := atlas(t, base, "/atlas/charges", token, sale(token)); err != nil || got != want {
			t.Errorf("%s: %d %v, want %d", token, got, err, want)
		}
	}
}

func TestAtlasTimeoutThatChargedIsIdempotent(t *testing.T) {
	s, base, _ := start(t)
	if _, _, err := atlas(t, base, "/atlas/charges", "k", sale("tok_timeout_cobrou")); err == nil {
		t.Fatal("expected a timeout")
	}
	status, body, err := atlas(t, base, "/atlas/charges", "k", sale("tok_timeout_cobrou"))
	if err != nil || status != 200 || body["status"] != "succeeded" || count(s) != 1 {
		t.Fatalf("%d %v %v charges=%d", status, body, err, count(s))
	}
	if status, _, _ := atlas(t, base, "/atlas/charges", "k", sale("tok_ok")); status != 409 {
		t.Fatalf("same key with another body: %d", status)
	}
}

func TestAtlasTimeoutThatDidNotCharge(t *testing.T) {
	s, base, _ := start(t)
	if _, _, err := atlas(t, base, "/atlas/charges", "k", sale("tok_timeout_sem_cobranca")); err == nil || count(s) != 0 {
		t.Fatal("expected a timeout without a charge")
	}
	if status, _, err := atlas(t, base, "/atlas/charges", "k", sale("tok_timeout_sem_cobranca")); err != nil || status != 200 {
		t.Fatalf("%d %v", status, err)
	}
}

func TestBorealTimeoutIsVisibleOnlyInQuery(t *testing.T) {
	s, base, hooks := start(t)
	form := url.Values{"type": {"sale"}, "amount": {"10.50"}, "currency": {"USD"}, "card_token": {"tok_timeout_boreal"}, "orderid": {"att_1"}}
	if _, err := boreal(t, base, "/boreal/transact", form); err == nil {
		t.Fatal("expected a timeout")
	}
	out, err := boreal(t, base, "/boreal/query", url.Values{"orderid": {"att_1"}})
	if err != nil || out.Get("count") != "1" || out.Get("response") != "1" || count(s) != 1 {
		t.Fatalf("%v %v", out, err)
	}
	if out, _ := boreal(t, base, "/boreal/query", url.Values{"orderid": {"att_x"}}); out.Get("count") != "0" {
		t.Fatalf("%v", out)
	}
	select {
	case h := <-hooks:
		t.Fatalf("unexpected webhook %v", h.event)
	case <-time.After(50 * time.Millisecond):
	}
}

func TestRefundBalance(t *testing.T) {
	_, base, _ := start(t)
	_, body, _ := atlas(t, base, "/atlas/charges", "k", sale("tok_ok"))
	path := "/atlas/charges/" + body["id"].(string) + "/refunds"
	if status, _, _ := atlas(t, base, path, "r1", `{"amount":1000}`); status != 200 {
		t.Fatal(status)
	}
	if status, _, _ := atlas(t, base, path, "r1", `{"amount":1000}`); status != 200 {
		t.Fatal("refund replay", status)
	}
	if status, _, _ := atlas(t, base, path, "r2", `{"amount":51}`); status != 400 {
		t.Fatal(status)
	}
	out, _ := boreal(t, base, "/boreal/transact", url.Values{"type": {"sale"}, "amount": {"10.50"}, "currency": {"USD"}, "card_token": {"tok_ok"}})
	id := out.Get("transactionid")
	out, _ = boreal(t, base, "/boreal/transact", url.Values{"type": {"refund"}, "amount": {"10.51"}, "transactionid": {id}})
	if out.Get("response") != "3" {
		t.Fatal(out)
	}
	out, _ = boreal(t, base, "/boreal/transact", url.Values{"type": {"refund"}, "amount": {"10.50"}, "transactionid": {id}})
	if out.Get("response") != "1" {
		t.Fatal(out)
	}
}

func TestDeclinesTwiceThenApproves(t *testing.T) {
	_, base, _ := start(t)
	for i, want := range []int{402, 402, 200} {
		if got, _, _ := atlas(t, base, "/atlas/charges", string(rune('a'+i)), sale("tok_sem_saldo_2x")); got != want {
			t.Fatalf("call %d: %d", i, got)
		}
	}
}

func TestWebhookIsDuplicatedAndSigned(t *testing.T) {
	_, base, hooks := start(t)
	atlas(t, base, "/atlas/charges", "k", sale("tok_so_webhook"))
	first, second := <-hooks, <-hooks
	if first.event["id"] != second.event["id"] || first.event["type"] != "charge.succeeded" {
		t.Fatalf("%v %v", first.event, second.event)
	}
	stamp, mac, _ := strings.Cut(strings.TrimPrefix(first.signature, "t="), ",v1=")
	if mac != sign("atlas_whsec", stamp+"."+first.body) {
		t.Fatal("bad signature")
	}
}

func TestPanelRefundNotifies(t *testing.T) {
	_, base, hooks := start(t)
	_, body, _ := atlas(t, base, "/atlas/charges", "k", sale("tok_ok"))
	<-hooks
	<-hooks
	res, err := http.Post(base+"/_admin/refunds", "application/json", strings.NewReader(`{"chargeId":"`+body["id"].(string)+`","amount":50}`))
	if err != nil || res.StatusCode != 200 {
		t.Fatal(res, err)
	}
	if h := <-hooks; h.event["type"] != "refund.succeeded" || h.event["refund_amount"] != float64(50) {
		t.Fatal(h.event)
	}
}
