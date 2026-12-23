package gateway

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"

	"desafio/internal/orquestrador/domain"
)

// GatewayHTTP adapts Atlas JSON and Boreal form requests to the same worker interface.
type GatewayHTTP struct {
	kind    string
	baseURL string
	key     string
	client  *http.Client
}

// NewGateway bounds gateway calls to five seconds and keeps redirected requests
// from replaying a payment or sending credentials to a different endpoint.
func NewGateway(kind, baseURL, key string) *GatewayHTTP {
	return &GatewayHTTP{
		kind: kind, baseURL: strings.TrimRight(baseURL, "/"), key: key,
		client: &http.Client{
			Timeout:       5 * time.Second,
			CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
		},
	}
}

func (g *GatewayHTTP) Name() string { return g.kind }

// ReplaySafe reports whether retries can reuse a provider idempotency key.
func (g *GatewayHTTP) ReplaySafe() bool { return g.kind == "atlas" }

// networkOutcome preserves uncertainty because the provider may have already
// committed the operation before the response was lost.
func networkOutcome(err error) domain.Outcome {
	if os.IsTimeout(err) {
		return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_timeout"}
	}
	return domain.Outcome{Kind: domain.Uncertain, Code: "gateway_transport_error"}
}

type atlasCharge struct {
	ID     string `json:"id"`
	Status string `json:"status"`
	Error  struct {
		Code string `json:"code"`
	} `json:"error"`
}

func atlasOutcome(c atlasCharge) domain.Outcome {
	switch c.Status {
	case "pending":
		return domain.Outcome{Kind: domain.Pending, Reference: c.ID}
	case "failed":
		return domain.Outcome{Kind: domain.Rejected, Code: c.Error.Code, Reference: c.ID}
	case "succeeded":
		if c.ID != "" {
			return domain.Outcome{Kind: domain.Approved, Reference: c.ID}
		}
	}
	return domain.Outcome{Kind: domain.Uncertain}
}

// Charge sends a traceable sale. Atlas uses the attempt ID as its idempotency
// key and Boreal receives it as the order ID used by status lookups.
func (g *GatewayHTTP) Charge(ctx context.Context, in domain.Request, id string) domain.Outcome {
	if g.kind == "boreal" {
		return g.boreal(ctx, "/boreal/transact", url.Values{
			"type": {"sale"}, "amount": {decimal(in.Amount)}, "currency": {in.Currency},
			"card_token": {in.CardToken}, "orderid": {id},
		})
	}
	body, _ := json.Marshal(map[string]any{
		"amount": in.Amount, "currency": in.Currency, "card_token": in.CardToken,
		"metadata": map[string]string{"attempt_id": id},
	})
	return g.atlasWrite(ctx, "/atlas/charges", id, body)
}

// Query checks the original attempt after an uncertain response. Multiple
// matches are ambiguous because they cannot identify a single charge result.
func (g *GatewayHTTP) Query(ctx context.Context, id string) domain.Outcome {
	if g.kind == "boreal" {
		return g.boreal(ctx, "/boreal/query", url.Values{"orderid": {id}})
	}
	status, raw, err := g.call(ctx, http.MethodGet, "/atlas/charges?attempt_id="+url.QueryEscape(id), "", nil)
	if err != nil {
		return networkOutcome(err)
	}
	if status != http.StatusOK {
		return domain.Outcome{Kind: domain.Uncertain}
	}
	var data struct {
		Data []atlasCharge `json:"data"`
	}
	if json.Unmarshal(raw, &data) != nil || data.Data == nil {
		return domain.Outcome{Kind: domain.Uncertain}
	}
	switch len(data.Data) {
	case 0:
		return domain.Outcome{Kind: domain.Absent}
	case 1:
		return atlasOutcome(data.Data[0])
	default:
		return domain.Outcome{Kind: domain.Uncertain, Code: "multiple_provider_charges"}
	}
}

// Refund targets the captured sale reference. Atlas also receives the refund
// ID as its idempotency key so a retry can retrieve the same result.
func (g *GatewayHTTP) Refund(ctx context.Context, chargeID, refundID string, amount int64) domain.Outcome {
	if g.kind == "boreal" {
		return g.boreal(ctx, "/boreal/transact", url.Values{
			"type": {"refund"}, "transactionid": {chargeID}, "amount": {decimal(amount)},
		})
	}
	body, _ := json.Marshal(map[string]int64{"amount": amount})
	return g.atlasWrite(ctx, "/atlas/charges/"+url.PathEscape(chargeID)+"/refunds", refundID, body)
}

func (g *GatewayHTTP) atlasWrite(ctx context.Context, path, id string, body []byte) domain.Outcome {
	status, raw, err := g.call(ctx, http.MethodPost, path, id, body)
	if err != nil {
		return networkOutcome(err)
	}
	var c atlasCharge
	if json.Unmarshal(raw, &c) != nil {
		return domain.Outcome{Kind: domain.Uncertain}
	}
	switch status {
	case http.StatusOK, http.StatusAccepted, http.StatusPaymentRequired:
		return atlasOutcome(c)
	case http.StatusServiceUnavailable:
		// Atlas documents this response body as an explicit non-processing result.
		if c.Error.Code == "unavailable" {
			return domain.Outcome{Kind: domain.Unprocessed, Code: c.Error.Code}
		}
	case http.StatusBadRequest, http.StatusUnauthorized, http.StatusNotFound:
		return domain.Outcome{Kind: domain.Rejected, Code: c.Error.Code}
	}
	return domain.Outcome{Kind: domain.Uncertain}
}

// boreal reads the status from the form response because the HTTP status
// alone cannot distinguish approval, rejection, and provider errors.
func (g *GatewayHTTP) boreal(ctx context.Context, path string, form url.Values) domain.Outcome {
	form.Set("security_key", g.key)
	status, raw, err := g.call(ctx, http.MethodPost, path, "", []byte(form.Encode()))
	if err != nil {
		return networkOutcome(err)
	}
	if status != http.StatusOK {
		return domain.Outcome{Kind: domain.Uncertain}
	}
	out, err := url.ParseQuery(string(raw))
	if err != nil {
		return domain.Outcome{Kind: domain.Uncertain}
	}
	if path == "/boreal/query" {
		switch out.Get("count") {
		case "0":
			return domain.Outcome{Kind: domain.Absent}
		case "1":
		default:
			return domain.Outcome{Kind: domain.Uncertain}
		}
	}
	ref := out.Get("transactionid")
	switch out.Get("response") {
	case "1":
		if ref != "" {
			return domain.Outcome{Kind: domain.Approved, Reference: ref}
		}
	case "2":
		code := map[string]string{"201": "do_not_honor", "202": "insufficient_funds", "252": "stolen_card"}[out.Get("response_code")]
		if code != "" {
			return domain.Outcome{Kind: domain.Rejected, Reference: ref, Code: code}
		}
	case "3":
		return domain.Outcome{Kind: domain.Unprocessed, Code: "provider_rejected_request"}
	}
	return domain.Outcome{Kind: domain.Uncertain}
}

func (g *GatewayHTTP) call(ctx context.Context, method, path, id string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, g.baseURL+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	if g.kind == "atlas" {
		req.Header.Set("Authorization", "Bearer "+g.key)
		req.Header.Set("Content-Type", "application/json")
		if id != "" {
			req.Header.Set("Idempotency-Key", id)
		}
	} else {
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	}
	res, err := g.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer res.Body.Close()
	raw, err := io.ReadAll(io.LimitReader(res.Body, 64<<10))
	return res.StatusCode, raw, err
}

// decimal converts cents to Boreal's decimal wire format without floating point.
func decimal(amount int64) string {
	return strconv.FormatInt(amount/100, 10) + fmt.Sprintf(".%02d", amount%100)
}
