package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"syscall"
	"time"

	"desafio/internal/orquestrador"
	"desafio/internal/orquestrador/adapter/awslocal"
	"desafio/internal/orquestrador/adapter/gateway"
	"desafio/internal/orquestrador/adapter/httpapi"
	"desafio/internal/orquestrador/port"
	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

func env(key, fallback string) string {
	if value := os.Getenv(key); value != "" {
		return value
	}
	return fallback
}

func main() {
	// Send structured logs to stdout so Docker can collect application events.
	log := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var err error
	switch {
	case len(os.Args) == 1:
		err = run(ctx, log)
	case os.Args[1] == "reconcile-refund":
		// Keep manual reconciliation available through the operator CLI.
		err = runRefundReconciliation(ctx, log, os.Args[2:])
	default:
		err = errors.New("comando desconhecido")
	}
	if err != nil {
		log.Error("orquestrador_falhou", "error", err)
		os.Exit(1)
	}
}

// loadAWSConfig supplies local credentials for the LocalStack endpoints.
func loadAWSConfig(ctx context.Context) (aws.Config, error) {
	return config.LoadDefaultConfig(ctx, config.WithRegion(env("AWS_REGION", "us-east-1")),
		config.WithCredentialsProvider(credentials.NewStaticCredentialsProvider("test", "test", "")))
}

func dynamoStore(cfg aws.Config, endpoint string) awslocal.Dynamo {
	return awslocal.Dynamo{
		Client: dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoint) }),
		Table:  env("PAYMENTS_TABLE", "orchestrator-payments"),
	}
}

// run prepares durable storage and the queue before accepting HTTP requests.
func run(ctx context.Context, log *slog.Logger) error {
	window, err := time.ParseDuration(env("BOREAL_RECONCILIATION_TIMEOUT", orquestrador.DefaultBorealReconciliationTimeout.String()))
	if err != nil || window <= 0 {
		return errors.New("BOREAL_RECONCILIATION_TIMEOUT deve ser uma duração positiva, por exemplo 10m")
	}
	messageAfter, err := time.ParseDuration(env("PAYMENT_WAIT_MESSAGE_AFTER", httpapi.DefaultPaymentWaitMessageAfter.String()))
	if err != nil || messageAfter <= 0 {
		return errors.New("PAYMENT_WAIT_MESSAGE_AFTER deve ser uma duração positiva, por exemplo 10s")
	}
	initCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	local := env("LOCALSTACK_URL", "http://localhost:4566")
	cfg, err := loadAWSConfig(initCtx)
	if err != nil {
		return err
	}
	db := dynamoStore(cfg, local)
	if err := db.Init(initCtx); err != nil {
		return err
	}
	queue := &awslocal.SQS{Client: sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(local) })}
	if err := queue.Init(initCtx, env("PAYMENTS_QUEUE", "orchestrator-work")); err != nil {
		return err
	}
	gateways := env("GATEWAY_URL", "http://localhost:9090")
	service := &orquestrador.Service{
		DB: db, Queue: queue, Log: log, BorealReconciliationTimeout: window,
		Gateways: []port.Gateway{
			gateway.NewGateway("atlas", gateways, env("ATLAS_KEY", "atlas_test_key")),
			gateway.NewGateway("boreal", gateways, env("BOREAL_KEY", "boreal_test_key")),
		},
	}
	renewals, _ := strconv.ParseBool(os.Getenv("ENABLE_INTERNAL_RENEWALS"))
	api := httpapi.HTTP{Service: service, Log: log, AtlasSecret: env("ATLAS_WEBHOOK_SECRET", "atlas_whsec"),
		BorealSecret: env("BOREAL_WEBHOOK_SECRET", "boreal_whsec"), EnableRenewals: renewals,
		PaymentWaitMessageAfter: messageAfter}
	server := &http.Server{Addr: env("HTTP_ADDR", ":8080"), Handler: api.Handler(), ReadHeaderTimeout: 3 * time.Second,
		ReadTimeout: 10 * time.Second, WriteTimeout: 15 * time.Second, IdleTimeout: 30 * time.Second}
	runCtx, stop := context.WithCancel(ctx)
	defer stop()
	workers := make(chan struct{})
	go func() { defer close(workers); service.Run(runCtx, 4) }()
	serverResult := make(chan error, 1)
	go func() { serverResult <- server.ListenAndServe() }()
	log.Info("orquestrador_online", "address", server.Addr, "workers", 4, "internal_renewals", renewals)
	select {
	case <-ctx.Done():
	case err = <-serverResult:
	}
	stop()
	// Stop accepting work and let active requests and deliveries finish within a budget.
	shutdown, cancelShutdown := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancelShutdown()
	shutdownErr := server.Shutdown(shutdown)
	select {
	case <-workers:
		log.Info("orquestrador_encerrado")
	case <-shutdown.Done():
		log.Warn("encerramento_atingiu_limite")
	}
	if err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return shutdownErr
}
