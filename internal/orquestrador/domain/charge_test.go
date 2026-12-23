package domain

import (
	"testing"
	"time"
)

func TestCascadePolicy(t *testing.T) {
	for _, tt := range []struct {
		name     string
		out      Outcome
		fallback bool
		status   string
	}{
		{"aprovado", Outcome{Kind: Approved, Reference: "charge"}, false, Captured},
		{"saldo", Outcome{Kind: Rejected, Code: "insufficient_funds"}, false, Declined},
		{"roubo", Outcome{Kind: Rejected, Code: "stolen_card"}, false, Declined},
		{"recusa recuperável", Outcome{Kind: Rejected, Code: "do_not_honor"}, true, Processing},
		{"indisponível", Outcome{Kind: Unprocessed}, true, Processing},
		{"pendente", Outcome{Kind: Pending}, false, Processing},
		{"timeout", Outcome{Kind: Uncertain}, false, Unknown},
	} {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Date(2027, 1, 15, 12, 0, 0, 0, time.UTC)
			p := Payment{Phase: PhaseSent, Attempts: []Attempt{{ID: "pay_1:1", Status: Processing}}}
			policy := ChargePolicy{GatewayCount: 2, RetryDelay: func(int) time.Duration { return time.Second }}
			if !p.ApplyChargeOutcome("pay_1:1", tt.out, now, policy) {
				t.Fatal("tentativa deveria ser atualizada")
			}
			if p.Status != tt.status || (p.Phase == PhaseReady) != tt.fallback {
				t.Fatalf("resultado %+v", p)
			}
		})
	}
}
