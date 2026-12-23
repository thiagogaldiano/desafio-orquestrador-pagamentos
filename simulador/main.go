// Simulador dos dois gateways do desafio: Atlas (JSON) e Boreal (formulário).
// O contrato está em simulador/README.md. Não altere este código na entrega.
package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"strconv"
	"sync"
	"time"
)

type charge struct {
	ID        string `json:"id"`
	Gateway   string `json:"gateway"`
	AttemptID string `json:"attemptId"`
	Amount    int64  `json:"amount"`
	Refunded  int64  `json:"refunded"`
	Currency  string `json:"currency"`
	CardToken string `json:"cardToken"`
	Status    string `json:"status"` // pending, succeeded, failed
	Code      string `json:"code,omitempty"`
}

type saved struct {
	fingerprint string
	status      int
	body        any
}

type hook struct{ url, secret string }

type simulator struct {
	mu       sync.Mutex
	seq      int
	charges  []*charge
	keys     map[string]saved // Idempotency-Key da Atlas
	hung     map[string]bool  // chaves que já travaram uma vez
	declines map[string]int   // recusas já dadas por tok_sem_saldo_2x

	atlasKey, borealKey   string
	atlasHook, borealHook hook
	hang, settle, early   time.Duration
	retryBase             time.Duration
	client                *http.Client
}

func newSimulator() *simulator {
	s := &simulator{
		atlasKey:   env("ATLAS_KEY", "atlas_test_key"),
		borealKey:  env("BOREAL_KEY", "boreal_test_key"),
		atlasHook:  hook{os.Getenv("ATLAS_WEBHOOK_URL"), env("ATLAS_WEBHOOK_SECRET", "atlas_whsec")},
		borealHook: hook{os.Getenv("BOREAL_WEBHOOK_URL"), env("BOREAL_WEBHOOK_SECRET", "boreal_whsec")},
		hang:       30 * time.Second,
		settle:     5 * time.Second,
		early:      time.Second,
		retryBase:  time.Second,
		client:     &http.Client{Timeout: 5 * time.Second},
	}
	s.clear()
	return s
}

func (s *simulator) clear() {
	s.charges, s.keys, s.hung, s.declines = nil, map[string]saved{}, map[string]bool{}, map[string]int{}
}

func (s *simulator) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	mux.HandleFunc("POST /atlas/charges", s.atlasAuth(s.atlasCharge))
	mux.HandleFunc("GET /atlas/charges", s.atlasAuth(s.atlasSearch))
	mux.HandleFunc("POST /atlas/charges/{id}/refunds", s.atlasAuth(s.atlasRefund))
	mux.HandleFunc("POST /boreal/transact", s.borealTransact)
	mux.HandleFunc("POST /boreal/query", s.borealQuery)
	mux.HandleFunc("GET /_admin/charges", s.adminCharges)
	mux.HandleFunc("POST /_admin/refunds", s.adminRefund)
	mux.HandleFunc("POST /_admin/reset", s.adminReset)
	return mux
}

// decide diz o que o banco responde para cada cartão de teste. Exige s.mu.
func (s *simulator) decide(gateway, token string) (code string) {
	switch token {
	case "tok_roubado":
		return "stolen_card"
	case "tok_sem_saldo":
		return "insufficient_funds"
	case "tok_sem_saldo_2x":
		if s.declines[token] < 2 {
			s.declines[token]++
			return "insufficient_funds"
		}
	case "tok_recusa_atlas", "tok_timeout_boreal":
		if gateway == "atlas" {
			return "do_not_honor"
		}
	case "tok_recusa_geral":
		return "do_not_honor"
	}
	return ""
}

// record grava a cobrança. Exige s.mu.
func (s *simulator) record(gateway, attempt, token, currency string, amount int64) *charge {
	s.seq++
	c := &charge{ID: fmt.Sprintf("%s_%06d", gateway[:2], s.seq), Gateway: gateway, AttemptID: attempt,
		Amount: amount, Currency: currency, CardToken: token, Status: "succeeded"}
	if c.Code = s.decide(gateway, token); c.Code != "" {
		c.Status = "failed"
	}
	s.charges = append(s.charges, c)
	return c
}

// find procura por id. Exige s.mu.
func (s *simulator) find(gateway, id string) *charge {
	for _, c := range s.charges {
		if c.Gateway == gateway && c.ID == id {
			return c
		}
	}
	return nil
}

// refund devolve o valor e diz se havia saldo. Exige s.mu.
func (s *simulator) refund(c *charge, amount int64) (string, bool) {
	if c.Status != "succeeded" || amount <= 0 || c.Refunded+amount > c.Amount {
		return "", false
	}
	c.Refunded += amount
	s.seq++
	return fmt.Sprintf("%s_re_%06d", c.Gateway[:2], s.seq), true
}

// ---- Atlas ----

func (s *simulator) atlasAuth(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer "+s.atlasKey {
			atlasError(w, http.StatusUnauthorized, "unauthorized", "invalid api key")
			return
		}
		next(w, r)
	}
}

func (s *simulator) atlasCharge(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Amount    int64  `json:"amount"`
		Currency  string `json:"currency"`
		CardToken string `json:"card_token"`
		Metadata  struct {
			AttemptID string `json:"attempt_id"`
		} `json:"metadata"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Amount <= 0 || in.Currency == "" || in.CardToken == "" {
		atlasError(w, http.StatusBadRequest, "invalid_request", "amount, currency and card_token are required")
		return
	}
	if in.CardToken == "tok_atlas_fora" {
		atlasError(w, http.StatusServiceUnavailable, "unavailable", "service unavailable, request was not processed")
		return
	}
	key, print := r.Header.Get("Idempotency-Key"), fmt.Sprintf("%+v", in)

	s.mu.Lock()
	if old, ok := s.keys[key]; ok && key != "" {
		s.mu.Unlock()
		if old.fingerprint != print {
			atlasError(w, http.StatusConflict, "idempotency_mismatch", "key already used with another body")
			return
		}
		writeJSON(w, old.status, old.body)
		return
	}
	if in.CardToken == "tok_timeout_sem_cobranca" && !s.hung[key] {
		if key != "" {
			s.hung[key] = true
		}
		s.mu.Unlock()
		s.wait(r, s.hang)
		return
	}
	c := s.record("atlas", in.Metadata.AttemptID, in.CardToken, in.Currency, in.Amount)
	status := http.StatusOK
	if c.Status == "failed" {
		status = http.StatusPaymentRequired
	}
	if in.CardToken == "tok_so_webhook" {
		c.Status, status = "pending", http.StatusAccepted
	}
	snapshot := *c
	body := atlasBody(snapshot)
	if key != "" {
		s.keys[key] = saved{print, status, body}
	}
	s.mu.Unlock()

	switch in.CardToken {
	case "tok_so_webhook":
		time.AfterFunc(s.settle, func() {
			s.mu.Lock()
			c.Status = "succeeded"
			done := *c
			s.mu.Unlock()
			s.notify(done, "charge.succeeded", "", 0)
		})
	case "tok_webhook_antes":
		go s.notify(snapshot, "charge.succeeded", "", 0)
		s.wait(r, s.early)
	case "tok_timeout_cobrou":
		go s.notify(snapshot, "charge.succeeded", "", 0)
		s.wait(r, s.hang)
	default:
		go s.notify(snapshot, "charge."+snapshot.Status, "", 0)
	}
	writeJSON(w, status, body)
}

func atlasBody(c charge) any {
	out := map[string]any{"id": c.ID, "status": c.Status, "amount": c.Amount, "refunded": c.Refunded,
		"currency": c.Currency, "metadata": map[string]string{"attempt_id": c.AttemptID}}
	if c.Code != "" {
		out["error"] = map[string]string{"code": c.Code, "message": "card was declined"}
	}
	return out
}

func (s *simulator) atlasSearch(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	data := []any{}
	for _, c := range s.charges {
		if c.Gateway == "atlas" && c.AttemptID == r.URL.Query().Get("attempt_id") {
			data = append(data, atlasBody(*c))
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"data": data})
}

func (s *simulator) atlasRefund(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Amount int64 `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		atlasError(w, http.StatusBadRequest, "invalid_request", "invalid body")
		return
	}
	key, print := r.Header.Get("Idempotency-Key"), fmt.Sprintf("refund %s %d", r.PathValue("id"), in.Amount)
	s.mu.Lock()
	if old, ok := s.keys[key]; ok && key != "" {
		s.mu.Unlock()
		if old.fingerprint != print {
			atlasError(w, http.StatusConflict, "idempotency_mismatch", "key already used with another body")
			return
		}
		writeJSON(w, old.status, old.body)
		return
	}
	c := s.find("atlas", r.PathValue("id"))
	if c == nil {
		s.mu.Unlock()
		atlasError(w, http.StatusNotFound, "resource_missing", "no such charge")
		return
	}
	id, ok := s.refund(c, in.Amount)
	snapshot := *c
	body := map[string]any{"id": id, "charge": c.ID, "amount": in.Amount, "status": "succeeded"}
	if ok && key != "" {
		s.keys[key] = saved{print, http.StatusOK, body}
	}
	s.mu.Unlock()
	if !ok {
		atlasError(w, http.StatusBadRequest, "amount_too_large", "refund exceeds the charge balance")
		return
	}
	go s.notify(snapshot, "refund.succeeded", id, in.Amount)
	writeJSON(w, http.StatusOK, body)
}

func atlasError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{"error": map[string]string{"code": code, "message": message}})
}

// ---- Boreal: sempre HTTP 200, o resultado está no campo response ----

var decimal = regexp.MustCompile(`^(\d{1,12})\.(\d{2})$`)

func parseAmount(v string) (int64, bool) {
	m := decimal.FindStringSubmatch(v)
	if m == nil {
		return 0, false
	}
	n, err := strconv.ParseInt(m[1]+m[2], 10, 64)
	return n, err == nil && n > 0
}

func borealReply(w http.ResponseWriter, response, code, text, id string) {
	v := url.Values{"response": {response}, "response_code": {code}, "responsetext": {text}, "transactionid": {id}}
	w.Header().Set("Content-Type", "application/x-www-form-urlencoded")
	fmt.Fprint(w, v.Encode())
}

func (s *simulator) borealTransact(w http.ResponseWriter, r *http.Request) {
	if r.FormValue("security_key") != s.borealKey {
		borealReply(w, "3", "300", "Authentication Failed", "")
		return
	}
	amount, ok := parseAmount(r.FormValue("amount"))
	if !ok {
		borealReply(w, "3", "300", "Invalid amount, use 10.00", "")
		return
	}
	switch r.FormValue("type") {
	case "sale":
		token := r.FormValue("card_token")
		if token == "" || r.FormValue("currency") == "" {
			borealReply(w, "3", "300", "card_token and currency are required", "")
			return
		}
		s.mu.Lock()
		c := *s.record("boreal", r.FormValue("orderid"), token, r.FormValue("currency"), amount)
		s.mu.Unlock()
		if token == "tok_timeout_boreal" { // cobra, trava e não avisa por webhook
			s.wait(r, s.hang)
		} else {
			go s.notify(c, "charge."+c.Status, "", 0)
		}
		response, code, text := borealResult(c)
		borealReply(w, response, code, text, c.ID)
	case "refund":
		s.mu.Lock()
		c := s.find("boreal", r.FormValue("transactionid"))
		if c == nil {
			s.mu.Unlock()
			borealReply(w, "3", "300", "Transaction not found", "")
			return
		}
		id, ok := s.refund(c, amount)
		snapshot := *c
		s.mu.Unlock()
		if !ok {
			borealReply(w, "3", "300", "Refund amount may not exceed the transaction balance", "")
			return
		}
		go s.notify(snapshot, "refund.succeeded", id, amount)
		borealReply(w, "1", "100", "SUCCESS", id)
	default:
		borealReply(w, "3", "300", "Invalid type", "")
	}
}

func borealResult(c charge) (response, code, text string) {
	switch c.Code {
	case "":
		return "1", "100", "SUCCESS"
	case "insufficient_funds":
		return "2", "202", "Insufficient funds"
	case "stolen_card":
		return "2", "252", "Stolen card"
	}
	return "2", "201", "Do not honor"
}

func (s *simulator) borealQuery(w http.ResponseWriter, r *http.Request) {
	if r.FormValue("security_key") != s.borealKey {
		borealReply(w, "3", "300", "Authentication Failed", "")
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	count, last := 0, charge{}
	for _, c := range s.charges {
		if c.Gateway == "boreal" && c.AttemptID == r.FormValue("orderid") {
			count, last = count+1, *c
		}
	}
	v := url.Values{"count": {strconv.Itoa(count)}}
	if count > 0 {
		response, code, text := borealResult(last)
		v.Set("transactionid", last.ID)
		v.Set("response", response)
		v.Set("response_code", code)
		v.Set("responsetext", text)
	}
	w.Header().Set("Content-Type", "application/x-www-form-urlencoded")
	fmt.Fprint(w, v.Encode())
}

// ---- Administração ----

func (s *simulator) adminCharges(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]charge, 0, len(s.charges))
	for _, c := range s.charges {
		out = append(out, *c)
	}
	writeJSON(w, http.StatusOK, out)
}

// adminRefund é o estorno feito à mão no painel do gateway: só o webhook avisa.
func (s *simulator) adminRefund(w http.ResponseWriter, r *http.Request) {
	var in struct {
		ChargeID string `json:"chargeId"`
		Amount   int64  `json:"amount"`
	}
	if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
		http.Error(w, "invalid body", http.StatusBadRequest)
		return
	}
	s.mu.Lock()
	c := s.find("atlas", in.ChargeID)
	if c == nil {
		c = s.find("boreal", in.ChargeID)
	}
	if c == nil {
		s.mu.Unlock()
		http.Error(w, "charge not found", http.StatusNotFound)
		return
	}
	id, ok := s.refund(c, in.Amount)
	snapshot := *c
	s.mu.Unlock()
	if !ok {
		http.Error(w, "refund exceeds the balance", http.StatusBadRequest)
		return
	}
	go s.notify(snapshot, "refund.succeeded", id, in.Amount)
	writeJSON(w, http.StatusOK, map[string]string{"refundId": id})
}

func (s *simulator) adminReset(w http.ResponseWriter, _ *http.Request) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.clear()
	w.WriteHeader(http.StatusNoContent)
}

// ---- Webhooks: todo evento é entregue duas vezes, com o mesmo id ----

func (s *simulator) notify(c charge, kind, refundID string, refundAmount int64) {
	target := s.atlasHook
	if c.Gateway == "boreal" {
		target = s.borealHook
	}
	if target.url == "" {
		return
	}
	s.mu.Lock()
	s.seq++
	id := fmt.Sprintf("evt_%06d", s.seq)
	s.mu.Unlock()
	event := map[string]any{"id": id, "type": kind, "created_at": time.Now().UTC().Format(time.RFC3339Nano),
		"charge_id": c.ID, "attempt_id": c.AttemptID, "amount": c.Amount, "currency": c.Currency}
	if c.Code != "" {
		event["code"] = c.Code
	}
	if refundID != "" {
		event["refund_id"], event["refund_amount"] = refundID, refundAmount
	}
	body, _ := json.Marshal(event)
	s.deliver(c.Gateway, target, body)
	s.deliver(c.Gateway, target, body)
}

func (s *simulator) deliver(gateway string, target hook, body []byte) {
	for try := 0; try < 4; try++ {
		if try > 0 {
			time.Sleep(s.retryBase << (try - 1))
		}
		req, err := http.NewRequest(http.MethodPost, target.url, bytes.NewReader(body))
		if err != nil {
			log.Printf("webhook %s: %v", gateway, err)
			return
		}
		req.Header.Set("Content-Type", "application/json")
		if gateway == "atlas" {
			t := strconv.FormatInt(time.Now().Unix(), 10)
			req.Header.Set("Atlas-Signature", "t="+t+",v1="+sign(target.secret, t+"."+string(body)))
		} else {
			req.Header.Set("X-Boreal-Signature", sign(target.secret, string(body)))
		}
		res, err := s.client.Do(req)
		if err != nil {
			log.Printf("webhook %s: %v", gateway, err)
			continue
		}
		res.Body.Close()
		if res.StatusCode/100 == 2 {
			return
		}
		log.Printf("webhook %s: status %d", gateway, res.StatusCode)
	}
}

func sign(secret, payload string) string {
	m := hmac.New(sha256.New, []byte(secret))
	m.Write([]byte(payload))
	return hex.EncodeToString(m.Sum(nil))
}

func (s *simulator) wait(r *http.Request, d time.Duration) {
	select {
	case <-r.Context().Done():
	case <-time.After(d):
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(body)
}

func env(name, fallback string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return fallback
}

func main() {
	addr := env("HTTP_ADDR", ":9090")
	log.Printf("simulador em %s", addr)
	log.Fatal(http.ListenAndServe(addr, newSimulator().handler()))
}
