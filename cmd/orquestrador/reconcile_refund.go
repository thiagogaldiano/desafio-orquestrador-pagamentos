package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"os"
	"strings"
	"time"

	"desafio/internal/orquestrador"
	"desafio/internal/orquestrador/domain"
)

// runRefundReconciliation records an operator-verified link using DynamoDB.
// This command completes an existing refund with no gateway submission.
func runRefundReconciliation(ctx context.Context, log *slog.Logger, args []string) error {
	flags := flag.NewFlagSet("reconcile-refund", flag.ContinueOnError)
	id := flags.String("refund-id", "", "ID do pedido interno de estorno")
	reference := flags.String("provider-reference", "", "referência do estorno confirmado pelo gateway")
	operator := flags.String("operator", "", "identificador do operador responsável")
	evidence := flags.String("evidence", "", "referência da evidência que comprova o vínculo")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	if flags.NArg() != 0 || strings.TrimSpace(*id) == "" || strings.TrimSpace(*reference) == "" ||
		strings.TrimSpace(*operator) == "" || strings.TrimSpace(*evidence) == "" {
		return domain.ErrInvalid
	}

	work, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	cfg, err := loadAWSConfig(work)
	if err != nil {
		return err
	}
	service := orquestrador.Service{DB: dynamoStore(cfg, env("LOCALSTACK_URL", "http://localhost:4566")), Log: log}
	refund, err := service.ReconcileRefund(work, *id, *reference, *operator, *evidence)
	if err != nil {
		return err
	}
	return json.NewEncoder(os.Stdout).Encode(map[string]string{
		"id": refund.ID, "status": refund.Status, "providerReference": refund.Reference,
	})
}
