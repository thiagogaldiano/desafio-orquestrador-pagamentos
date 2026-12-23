package orquestrador

import (
	"context"
	"errors"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"desafio/internal/orquestrador/adapter/awslocal"
	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// TestConcorrenciaNoDynamoEEntregaSQS verifies that DynamoDB version checks and
// real SQS deliveries preserve idempotency, refund limits, and renewal ownership.
func TestConcorrenciaNoDynamoEEntregaSQS(t *testing.T) {
	endpoint := os.Getenv("TEST_LOCALSTACK_URL")
	if endpoint == "" {
		t.Skip("defina TEST_LOCALSTACK_URL para executar contra o LocalStack")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	cfg := aws.Config{Region: "us-east-1", Credentials: credentials.NewStaticCredentialsProvider("test", "test", "")}
	ddb := dynamodb.NewFromConfig(cfg, func(o *dynamodb.Options) { o.BaseEndpoint = aws.String(endpoint) })
	db := awslocal.Dynamo{Client: ddb, Table: newID("test-payments")}
	if err := db.Init(ctx); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := ddb.DeleteTable(context.Background(), &dynamodb.DeleteTableInput{TableName: &db.Table})
		if err != nil {
			t.Error(err)
		}
	})
	q := &awslocal.SQS{Client: sqs.NewFromConfig(cfg, func(o *sqs.Options) { o.BaseEndpoint = aws.String(endpoint) })}
	if err := q.Init(ctx, newID("test-payments")); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_, err := q.Client.DeleteQueue(context.Background(), &sqs.DeleteQueueInput{QueueUrl: &q.URL})
		if err != nil {
			t.Error(err)
		}
	})
	var charges atomic.Int32
	s := Service{DB: db, Queue: q, Gateways: []port.Gateway{testGateway{name: "atlas", charge: func(string) domain.Outcome {
		charges.Add(1)
		return domain.Outcome{Kind: domain.Approved, Reference: "at_1"}
	}}}}
	type result struct {
		id  string
		err error
	}
	results := make(chan result, 8)
	for range 8 {
		go func() {
			id, err := s.CreatePayment(ctx, "same-key", request())
			results <- result{id, err}
		}()
	}
	var id string
	for range 8 {
		res := <-results
		if res.err != nil {
			t.Fatal(res.err)
		}
		if id != "" && id != res.id {
			t.Fatal("mais de um pagamento para a mesma chave")
		}
		id = res.id
	}
	in := request()
	in.Amount++
	if _, err := s.CreatePayment(ctx, "same-key", in); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("esperava conflito, obtido %v", err)
	}

	// A API permaneceu sem publicador durante toda a criação. Um publicador novo encontra o trabalho.
	publisher := Service{DB: db, Queue: q}
	if err := publisher.PublishOnce(ctx); err != nil {
		t.Fatal(err)
	}
	messages, err := q.Receive(ctx)
	if err != nil || len(messages) != 1 || messages[0].ID != "p#"+id {
		t.Fatalf("mensagens %+v, erro %v", messages, err)
	}
	var group sync.WaitGroup
	for range 2 {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := s.Process(ctx, messages[0].ID); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	if err := q.Delete(ctx, messages[0]); err != nil {
		t.Fatal(err)
	}
	if got := charges.Load(); got != 1 {
		t.Fatalf("%d cobranças", got)
	}
	p, err := s.Payment(ctx, id)
	if err != nil || p.Status != domain.Captured {
		t.Fatalf("estado %+v, erro %v", p, err)
	}

	for i, key := range []string{"refund-a", "refund-b"} {
		go func(amount int64, key string) {
			id, err := s.CreateRefund(ctx, p.ID, key, amount)
			results <- result{id, err}
		}(700+int64(i), key)
	}
	accepted := 0
	for range 2 {
		res := <-results
		if res.err == nil {
			accepted++
		} else if !errors.Is(res.err, domain.ErrBalance) {
			t.Fatal(res.err)
		}
	}
	if accepted != 1 {
		t.Fatalf("%d reservas aprovadas", accepted)
	}
	subID, err := s.CreateSubscription(ctx, "subscription-key", request(), 30)
	if err != nil {
		t.Fatal(err)
	}
	start := time.Now().UTC()
	for range 2 {
		group.Add(1)
		go func() {
			defer group.Done()
			if err := s.Process(ctx, "s#"+subID); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	sub, err := s.Subscription(ctx, subID)
	if err != nil || len(sub.PaymentIDs) != 1 {
		t.Fatalf("ciclo duplicado: %+v, %v", sub, err)
	}
	if err := s.Process(ctx, "p#"+sub.PaymentIDs[0]); err != nil {
		t.Fatal(err)
	}
	if _, err := s.RunRenewals(ctx, start.Add(time.Hour)); err != nil {
		t.Fatal(err)
	}
	sub, err = s.Subscription(ctx, subID)
	if err != nil || !sub.NextChargeAt.Equal(sub.CycleDue) || sub.NextChargeAt.Before(start.AddDate(0, 0, 29)) {
		t.Fatalf("vencimento inesperado após aprovação: %+v, %v", sub, err)
	}
	through := sub.NextChargeAt.Add(time.Hour)
	for range 2 {
		group.Add(1)
		go func() {
			defer group.Done()
			if _, err := s.RunRenewals(ctx, through); err != nil {
				t.Error(err)
			}
		}()
	}
	group.Wait()
	sub, err = s.Subscription(ctx, subID)
	if err != nil || len(sub.PaymentIDs) != 2 {
		t.Fatalf("renovação duplicada: %+v, %v", sub, err)
	}

	t.Run("conciliacao preserva o saldo confirmado", func(t *testing.T) {
		testRefundReconciliation(t, db)
	})
	t.Run("referencia do provedor vinculada uma vez", func(t *testing.T) {
		testUniqueRefundConfirmation(t, db)
	})
	t.Run("renovacao manual reporta escrita parcial e aceita repeticao", func(t *testing.T) {
		testRenewalConflicts(t, db)
	})
}
