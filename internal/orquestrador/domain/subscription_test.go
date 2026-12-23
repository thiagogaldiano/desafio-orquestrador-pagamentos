package domain

import (
	"testing"
	"time"
)

func TestAssinaturaMantemDatasEEncerraRetentativas(t *testing.T) {
	now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
	sub := Subscription{Status: Active, CycleDue: now, NextChargeAt: now, IntervalDays: 30}
	code := "insufficient_funds"
	p := Payment{Status: Declined, Attempts: []Attempt{{DeclineCode: &code}}}
	for i := 1; i <= 3; i++ {
		sub.Advance(p, now.Add(time.Duration(i-1)*24*time.Hour))
		if sub.Retry != i || !sub.NextChargeAt.Equal(now.Add(time.Duration(i)*24*time.Hour)) {
			t.Fatalf("%+v", sub)
		}
	}
	sub.Advance(p, now.Add(72*time.Hour))
	if sub.Status != PastDue {
		t.Fatalf("%+v", sub)
	}
	sub = Subscription{Status: Active, CycleDue: now, IntervalDays: 30}
	sub.Advance(Payment{Status: Captured}, now.Add(2*time.Hour))
	if !sub.NextChargeAt.Equal(now.AddDate(0, 0, 30)) {
		t.Fatalf("%+v", sub)
	}
}
