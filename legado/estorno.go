// Package legado contains the original Boreal refund worker.
// See INCIDENTE.md for the incident and the remaining limitations.
package legado

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

type Attempt struct {
	Ordinal           int
	Kind              string // SALE or REFUND
	Status            string // CAPTURED, DECLINED, FAILED
	ProviderReference string
	Amount            int64
}

type Payment struct {
	ID       string
	Captured int64
	Refunded int64
	Attempts []Attempt
}

type RefundCommand struct {
	ID        string  `json:"id"`
	PaymentID string  `json:"paymentId"`
	Amount    float64 `json:"amount"` // Amount in dollars, for example 19.99.
	Reason    string  `json:"reason"`
}

type Store interface {
	GetPayment(ctx context.Context, id string) (Payment, error)
	SavePayment(ctx context.Context, p Payment) error
	// MarkProcessed records the command ID and reports whether it was newly recorded.
	MarkProcessed(ctx context.Context, commandID string) (bool, error)
}

type Queue interface {
	Receive(ctx context.Context) ([]Message, error)
	Delete(ctx context.Context, m Message) error
}

type Message struct {
	Body    string
	Receipt string
}

type Worker struct {
	Store       Store
	Queue       Queue
	GatewayURL  string
	SecurityKey string
}

// Run consumes refund commands serially under the original queue policy.
func (w *Worker) Run(ctx context.Context) error {
	for ctx.Err() == nil {
		messages, err := w.Queue.Receive(ctx)
		if err != nil {
			return err
		}
		for _, m := range messages {
			if err := w.handle(ctx, m); err != nil {
				log.Printf("estorno falhou: %v", err)
			}
			// The legacy policy acknowledges a delivery even after a handler error,
			// which can discard a refund that still needs to be processed.
			if err := w.Queue.Delete(ctx, m); err != nil {
				log.Printf("nao apagou a mensagem: %v", err)
			}
		}
	}
	return ctx.Err()
}

func (w *Worker) handle(ctx context.Context, m Message) error {
	var cmd RefundCommand
	if err := json.Unmarshal([]byte(m.Body), &cmd); err != nil {
		return err
	}
	// This early marker suppresses duplicate command IDs. A failure later in
	// the handler can also prevent the original command from being retried.
	fresh, err := w.Store.MarkProcessed(ctx, cmd.ID)
	if err != nil {
		return err
	}
	if !fresh {
		return nil
	}

	p, err := w.Store.GetPayment(ctx, cmd.PaymentID)
	if err != nil {
		return err
	}
	// Preserve the legacy conversion. Floating-point truncation can lose a cent.
	amount := int64(cmd.Amount * 100)
	if p.Refunded+amount > p.Captured {
		return errors.New("valor maior que o saldo")
	}

	target := settledAttempt(p.Attempts)
	if target == nil {
		return errors.New("nenhuma tentativa capturada")
	}

	reference, err := w.refund(target.ProviderReference, amount)
	if err != nil {
		return err
	}

	p.Refunded += amount
	p.Attempts = append(p.Attempts, Attempt{
		Ordinal:           len(p.Attempts) + 1,
		Kind:              "REFUND",
		Status:            "CAPTURED",
		ProviderReference: reference,
		Amount:            amount,
	})
	return w.Store.SavePayment(ctx, p)
}

// settledAttempt selects the captured sale. Boreal expects the original sale
// reference even when a newer refund attempt also has CAPTURED status.
func settledAttempt(attempts []Attempt) *Attempt {
	var last *Attempt
	for i := range attempts {
		if attempts[i].Kind != "SALE" || attempts[i].Status != "CAPTURED" {
			continue
		}
		if last == nil || attempts[i].Ordinal > last.Ordinal {
			last = &attempts[i]
		}
	}
	return last
}

func (w *Worker) refund(reference string, amount int64) (string, error) {
	form := url.Values{
		"security_key":  {w.SecurityKey},
		"type":          {"refund"},
		"transactionid": {reference},
		"amount":        {strconv.FormatFloat(float64(amount)/100, 'f', 2, 64)},
	}
	for try := 1; try <= 5; try++ {
		// Keep the form, which includes the provider credential, out of logs.
		log.Printf("estornando tentativa=%d", try)
		res, err := http.Post(w.GatewayURL, "application/x-www-form-urlencoded", strings.NewReader(form.Encode()))
		if err != nil {
			time.Sleep(time.Minute)
			continue
		}
		raw, readErr := io.ReadAll(res.Body)
		res.Body.Close()
		if readErr != nil {
			return "", readErr
		}
		out, err := url.ParseQuery(string(raw))
		if err != nil {
			return "", err
		}
		// Boreal can send HTTP 200 for a rejected refund. Require an approved
		// form response and the refund reference before updating the ledger.
		if res.StatusCode != http.StatusOK || out.Get("response") != "1" || out.Get("transactionid") == "" {
			return "", errors.New("gateway não confirmou o estorno")
		}
		return out.Get("transactionid"), nil
	}
	return "", errors.New("gateway indisponivel")
}
