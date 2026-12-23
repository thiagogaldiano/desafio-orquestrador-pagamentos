package orquestrador

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"desafio/internal/orquestrador/adapter/httpapi"
	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"
)

type renewalConflictStore struct {
	port.Store
	blockedID string
	attempts  int
}

func (s *renewalConflictStore) Write(ctx context.Context, records ...port.Entry) error {
	for _, record := range records {
		if record.ID == s.blockedID {
			s.attempts++
			return domain.ErrConflict
		}
	}
	return s.Store.Write(ctx, records...)
}

func TestRenovacaoManualReportaConflitosSemDuplicarCiclos(t *testing.T) {
	testRenewalConflicts(t, newMemoryStore())
}

func testRenewalConflicts(t *testing.T, db port.Store) {
	t.Helper()
	ctx := t.Context()
	now := time.Date(2020, 1, 15, 12, 0, 0, 0, time.UTC)
	through := now.Add(30 * time.Minute)
	s := &Service{DB: db, Now: func() time.Time { return now }}
	blockedID, err := s.CreateSubscription(ctx, "renewals-blocked", request(), 30)
	if err != nil {
		t.Fatal(err)
	}
	otherID, err := s.CreateSubscription(ctx, "renewals-other", request(), 30)
	if err != nil {
		t.Fatal(err)
	}
	blocked := &renewalConflictStore{Store: db, blockedID: "s#" + blockedID}
	s.DB = blocked
	handler := httpapi.HTTP{Service: s, EnableRenewals: true}.Handler()
	run := func(wantStatus, wantCount int) {
		t.Helper()
		rec := httptest.NewRecorder()
		body := strings.NewReader(`{"now":"2020-01-15T12:30:00Z"}`)
		handler.ServeHTTP(rec, httptest.NewRequest(http.MethodPost, "/internal/run-renewals", body))
		var result struct {
			SubscriptionsScheduled *int
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
			t.Fatal(err)
		}
		if rec.Code != wantStatus || result.SubscriptionsScheduled == nil || *result.SubscriptionsScheduled != wantCount {
			t.Fatalf("HTTP %d %s, expected HTTP %d with %d scheduled", rec.Code, rec.Body, wantStatus, wantCount)
		}
	}

	run(http.StatusServiceUnavailable, 1)
	if blocked.attempts != 8 {
		t.Fatalf("expected 8 write attempts, got %d", blocked.attempts)
	}
	blockedSub, err := s.Subscription(ctx, blockedID)
	if err != nil || len(blockedSub.PaymentIDs) != 0 || !blockedSub.RunUntil.IsZero() {
		t.Fatalf("a conflicted write changed the subscription: %+v, %v", blockedSub, err)
	}

	s.DB = db
	run(http.StatusAccepted, 1)
	run(http.StatusAccepted, 0)
	for _, id := range []string{blockedID, otherID} {
		sub, err := s.Subscription(ctx, id)
		if err != nil || len(sub.PaymentIDs) != 1 || !sub.RunUntil.Equal(through) {
			t.Fatalf("expected one cycle and the requested horizon: %+v, %v", sub, err)
		}
	}
}
