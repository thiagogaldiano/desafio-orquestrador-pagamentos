package httpapi

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

// Application is the set of use cases exposed through the HTTP routes.
type Application interface {
	CreatePayment(context.Context, string, domain.Request) (string, error)
	Payment(context.Context, string) (domain.Payment, error)
	CreateRefund(context.Context, string, string, int64) (string, error)
	Refund(context.Context, string) (domain.Refund, error)
	CreateSubscription(context.Context, string, domain.Request, int) (string, error)
	Subscription(context.Context, string) (domain.Subscription, error)
	RunRenewals(context.Context, time.Time) (int, error)
	ApplyEvent(context.Context, string, port.Event) error
}

// DefaultPaymentWaitMessageAfter is the wait before showing the customer a progress message.
const DefaultPaymentWaitMessageAfter = 10 * time.Second

// HTTP exposes payment operations and authenticates gateway events at the API boundary.
type HTTP struct {
	Service                 Application
	Log                     *slog.Logger
	Now                     func() time.Time
	AtlasSecret             string
	BorealSecret            string
	EnableRenewals          bool
	PaymentWaitMessageAfter time.Duration
}

func (h HTTP) log() *slog.Logger {
	if h.Log != nil {
		return h.Log
	}
	return slog.Default()
}

func (h HTTP) now() time.Time {
	if h.Now != nil {
		return h.Now().UTC()
	}
	return time.Now().UTC()
}

// Handler registers regular routes and enables the explicit renewal clock only
// when configured for testing.
func (h HTTP) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		reply(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("POST /v1/payments", h.createPayment)
	mux.HandleFunc("GET /v1/payments/{id}", h.getPayment)
	mux.HandleFunc("POST /v1/payments/{id}/refunds", h.createRefund)
	mux.HandleFunc("GET /v1/refunds/{id}", h.getRefund)
	mux.HandleFunc("POST /v1/subscriptions", h.createSubscription)
	mux.HandleFunc("GET /v1/subscriptions/{id}", h.getSubscription)
	mux.HandleFunc("POST /webhooks/atlas", h.webhook("atlas", h.AtlasSecret))
	mux.HandleFunc("POST /webhooks/boreal", h.webhook("boreal", h.BorealSecret))
	if h.EnableRenewals {
		mux.HandleFunc("POST /internal/run-renewals", h.runRenewals)
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &responseLog{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		mux.ServeHTTP(rec, r)
		// Log the route pattern and result to keep request bodies out of diagnostics.
		h.log().Info("http_requisicao", "method", r.Method, "route", r.Pattern,
			"http_status", rec.status, "duration_ms", time.Since(start).Milliseconds())
	})
}

type responseLog struct {
	http.ResponseWriter
	status int
}

func (r *responseLog) WriteHeader(status int) {
	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func reply(w http.ResponseWriter, status int, data any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}

// replyError translates domain errors into client responses and keeps backend
// details out of the response body.
func (h HTTP) replyError(w http.ResponseWriter, err error) {
	status, message := http.StatusServiceUnavailable, "Serviço temporariamente indisponível."
	switch {
	case errors.Is(err, domain.ErrInvalid):
		status, message = http.StatusBadRequest, "Pedido inválido."
	case errors.Is(err, domain.ErrMissing):
		status, message = http.StatusNotFound, "Recurso não encontrado."
	case errors.Is(err, domain.ErrConflict):
		status, message = http.StatusConflict, "Pedido em conflito com o estado atual."
	case errors.Is(err, domain.ErrBalance):
		status, message = http.StatusConflict, "Saldo indisponível para estorno."
	default:
		h.log().Warn("http_falha_interna", "error_type", fmt.Sprintf("%T", err))
	}
	reply(w, status, map[string]string{"message": message})
}

// decode accepts one bounded JSON document so extra values and unknown fields
// cannot be silently ignored in a payment request.
func decode(w http.ResponseWriter, r *http.Request, out any) error {
	d := json.NewDecoder(http.MaxBytesReader(w, r.Body, 32<<10))
	d.DisallowUnknownFields()
	if err := d.Decode(out); err != nil {
		return domain.ErrInvalid
	}
	if err := d.Decode(new(any)); err != io.EOF {
		return domain.ErrInvalid
	}
	return nil
}

// createPayment returns a polling URL after durable acceptance. The worker
// handles provider processing asynchronously.
func (h HTTP) createPayment(w http.ResponseWriter, r *http.Request) {
	var in domain.Request
	if err := decode(w, r, &in); err != nil {
		h.replyError(w, err)
		return
	}
	id, err := h.Service.CreatePayment(r.Context(), r.Header.Get("Idempotency-Key"), in)
	if err != nil {
		h.replyError(w, err)
		return
	}
	w.Header().Set("Location", "/v1/payments/"+id)
	reply(w, http.StatusAccepted, map[string]string{"id": id, "status": domain.Processing})
}

// getPayment shows progress once a pending payment reaches the configured wait.
func (h HTTP) getPayment(w http.ResponseWriter, r *http.Request) {
	p, err := h.Service.Payment(r.Context(), r.PathValue("id"))
	if err != nil {
		h.replyError(w, err)
		return
	}
	data := map[string]any{"id": p.ID, "status": p.Status, "amount": p.Input.Amount, "currency": p.Input.Currency,
		"refundedAmount": p.RefundedAmount, "attempts": p.Attempts}
	delay := h.PaymentWaitMessageAfter
	if delay <= 0 {
		delay = DefaultPaymentWaitMessageAfter
	}
	if start := p.WaitStartedAt(); (p.Status == domain.Processing || p.Status == domain.Unknown) &&
		!start.IsZero() && h.now().Sub(start) >= delay {
		data["message"] = "Seu pagamento ainda está em andamento. Por favor, aguarde a confirmação e acompanhe o status por aqui."
	}
	reply(w, http.StatusOK, data)
}

// createRefund acknowledges a reservation and exposes a separate URL for its outcome.
func (h HTTP) createRefund(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Amount int64 `json:"amount"`
	}
	if err := decode(w, r, &in); err != nil {
		h.replyError(w, err)
		return
	}
	id, err := h.Service.CreateRefund(r.Context(), r.PathValue("id"), r.Header.Get("Idempotency-Key"), in.Amount)
	if err != nil {
		h.replyError(w, err)
		return
	}
	w.Header().Set("Location", "/v1/refunds/"+id)
	reply(w, http.StatusAccepted, map[string]string{"id": id, "status": domain.Processing})
}

func (h HTTP) getRefund(w http.ResponseWriter, r *http.Request) {
	ref, err := h.Service.Refund(r.Context(), r.PathValue("id"))
	if err != nil {
		h.replyError(w, err)
		return
	}
	reply(w, http.StatusOK, map[string]any{"id": ref.ID, "status": ref.Status, "amount": ref.Amount})
}

// createSubscription acknowledges the subscription after scheduling its first cycle.
func (h HTTP) createSubscription(w http.ResponseWriter, r *http.Request) {
	var in struct {
		domain.Request
		IntervalDays int `json:"intervalDays"`
	}
	if err := decode(w, r, &in); err != nil {
		h.replyError(w, err)
		return
	}
	id, err := h.Service.CreateSubscription(r.Context(), r.Header.Get("Idempotency-Key"), in.Request, in.IntervalDays)
	if err != nil {
		h.replyError(w, err)
		return
	}
	w.Header().Set("Location", "/v1/subscriptions/"+id)
	reply(w, http.StatusCreated, map[string]string{"id": id, "status": domain.Active})
}

func (h HTTP) getSubscription(w http.ResponseWriter, r *http.Request) {
	sub, err := h.Service.Subscription(r.Context(), r.PathValue("id"))
	if err != nil {
		h.replyError(w, err)
		return
	}
	var next *time.Time
	if !sub.NextChargeAt.IsZero() {
		next = &sub.NextChargeAt
	}
	reply(w, http.StatusOK, map[string]any{"id": sub.ID, "status": sub.Status, "nextChargeAt": next, "paymentIds": sub.PaymentIDs})
}

func (h HTTP) runRenewals(w http.ResponseWriter, r *http.Request) {
	var in struct {
		Now time.Time `json:"now"`
	}
	if err := decode(w, r, &in); err != nil || in.Now.IsZero() {
		h.replyError(w, domain.ErrInvalid)
		return
	}
	count, err := h.Service.RunRenewals(r.Context(), in.Now.UTC())
	if err != nil {
		h.log().Warn("renovacoes_agendamento_incompleto", "scheduled", count, "error_type", fmt.Sprintf("%T", err))
		reply(w, http.StatusServiceUnavailable, map[string]any{
			"subscriptionsScheduled": count,
			"message":                "Agendamento incompleto. Tente novamente com a mesma data.",
		})
		return
	}
	reply(w, http.StatusAccepted, map[string]int{"subscriptionsScheduled": count})
}

// webhook authenticates the original bytes before decoding and applying the event.
func (h HTTP) webhook(gateway, secret string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 64<<10))
		if err != nil {
			h.replyError(w, domain.ErrInvalid)
			return
		}
		if !verifyWebhook(gateway, secret, r.Header, body, h.now()) {
			h.log().Warn("webhook_assinatura_invalida", "gateway", gateway)
			reply(w, http.StatusUnauthorized, map[string]string{"message": "Assinatura inválida."})
			return
		}
		var event port.Event
		if err := json.Unmarshal(body, &event); err != nil {
			h.replyError(w, domain.ErrInvalid)
			return
		}
		if err := h.Service.ApplyEvent(r.Context(), gateway, event); err != nil {
			h.replyError(w, err)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}
}

// verifyWebhook uses each provider's signed message format. Atlas timestamps
// also limit how long a delivered signature is accepted.
func verifyWebhook(gateway, secret string, headers http.Header, body []byte, now time.Time) bool {
	if secret == "" {
		return false
	}
	mac := hmac.New(sha256.New, []byte(secret))
	signature := headers.Get("X-Boreal-Signature")
	if gateway == "atlas" {
		stamp, digest, ok := strings.Cut(headers.Get("Atlas-Signature"), ",v1=")
		if !ok || !strings.HasPrefix(stamp, "t=") {
			return false
		}
		stamp = strings.TrimPrefix(stamp, "t=")
		seconds, err := strconv.ParseInt(stamp, 10, 64)
		if err != nil || time.Unix(seconds, 0).Before(now.Add(-5*time.Minute)) || time.Unix(seconds, 0).After(now.Add(5*time.Minute)) {
			return false
		}
		mac.Write([]byte(stamp + "."))
		signature = digest
	}
	mac.Write(body)
	received, err := hex.DecodeString(signature)
	return err == nil && hmac.Equal(received, mac.Sum(nil))
}
