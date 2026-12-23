package domain

import (
	"errors"
	"testing"
)

func TestRefundBalanceCountsReservationsAndProviderCredits(t *testing.T) {
	p := Payment{Status: Captured, Input: Request{Amount: 1050},
		Refunds: []Refund{{ID: "ref_1", Amount: 500, Status: Processing}}}

	if !p.CanReserveRefund(550) || p.CanReserveRefund(551) {
		t.Fatal("o saldo deve considerar a reserva de 500")
	}
	for range 2 {
		if err := p.RecordRefund("atlas", "at_ref_1", 500); err != nil {
			t.Fatal(err)
		}
	}
	if p.RefundedAmount != 500 || !errors.Is(p.RecordRefund("atlas", "at_ref_1", 501), ErrConflict) {
		t.Fatal("uma referência deve aplicar somente um crédito com o valor confirmado")
	}

	p.Refunds[0].Confirm("at_ref_1")
	if !p.CanReserveRefund(550) || p.CanReserveRefund(551) {
		t.Fatal("confirmar um estorno deve liberar sua reserva e preservar o crédito")
	}
}
