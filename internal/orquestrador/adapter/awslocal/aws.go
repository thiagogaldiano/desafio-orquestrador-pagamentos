package awslocal

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"desafio/internal/orquestrador/domain"
	"desafio/internal/orquestrador/port"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	ddb "github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/aws-sdk-go-v2/service/sqs"
)

// Dynamo stores the source of truth for payments and work eligibility.
type Dynamo struct {
	Client *dynamodb.Client
	Table  string
}

const dueIndex = "due-index"
const renewalIndex = "renewal-index"

func av(s string) ddb.AttributeValue { return &ddb.AttributeValueMemberS{Value: s} }
func num(n int64) ddb.AttributeValue {
	return &ddb.AttributeValueMemberN{Value: strconv.FormatInt(n, 10)}
}

// Init provisions the document table and sparse indexes used to find eligible
// work and subscription renewals without scanning the table.
func (d Dynamo) Init(ctx context.Context) error {
	defs := []ddb.AttributeDefinition{
		{AttributeName: aws.String("id"), AttributeType: ddb.ScalarAttributeTypeS},
		{AttributeName: aws.String("schedule"), AttributeType: ddb.ScalarAttributeTypeS},
		{AttributeName: aws.String("due"), AttributeType: ddb.ScalarAttributeTypeN},
		{AttributeName: aws.String("renewal"), AttributeType: ddb.ScalarAttributeTypeS},
		{AttributeName: aws.String("renewalDue"), AttributeType: ddb.ScalarAttributeTypeN},
	}
	key := func(name string, kind ddb.KeyType) ddb.KeySchemaElement {
		return ddb.KeySchemaElement{AttributeName: aws.String(name), KeyType: kind}
	}
	_, err := d.Client.CreateTable(ctx, &dynamodb.CreateTableInput{
		TableName: &d.Table, AttributeDefinitions: defs, BillingMode: ddb.BillingModePayPerRequest,
		KeySchema: []ddb.KeySchemaElement{key("id", ddb.KeyTypeHash)},
		GlobalSecondaryIndexes: []ddb.GlobalSecondaryIndex{{
			IndexName:  aws.String(dueIndex),
			KeySchema:  []ddb.KeySchemaElement{key("schedule", ddb.KeyTypeHash), key("due", ddb.KeyTypeRange)},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeInclude, NonKeyAttributes: []string{"v"}},
		}, {
			IndexName:  aws.String(renewalIndex),
			KeySchema:  []ddb.KeySchemaElement{key("renewal", ddb.KeyTypeHash), key("renewalDue", ddb.KeyTypeRange)},
			Projection: &ddb.Projection{ProjectionType: ddb.ProjectionTypeInclude, NonKeyAttributes: []string{"v"}},
		}},
	})
	var exists *ddb.ResourceInUseException
	if err != nil && !errors.As(err, &exists) {
		return err
	}
	return dynamodb.NewTableExistsWaiter(d.Client).Wait(ctx, &dynamodb.DescribeTableInput{TableName: &d.Table}, 30*time.Second)
}

// Get reads the latest document version before a worker makes a state decision.
func (d Dynamo) Get(ctx context.Context, id string) (port.Entry, error) {
	out, err := d.Client.GetItem(ctx, &dynamodb.GetItemInput{
		TableName: &d.Table, Key: map[string]ddb.AttributeValue{"id": av(id)}, ConsistentRead: aws.Bool(true),
	})
	if err != nil {
		return port.Entry{}, err
	}
	if len(out.Item) == 0 {
		return port.Entry{}, domain.ErrMissing
	}
	return decodeEntry(out.Item)
}

func decodeEntry(item map[string]ddb.AttributeValue) (port.Entry, error) {
	id, idOK := item["id"].(*ddb.AttributeValueMemberS)
	version, vOK := item["v"].(*ddb.AttributeValueMemberN)
	if !idOK || !vOK {
		return port.Entry{}, fmt.Errorf("registro DynamoDB inválido")
	}
	v, err := strconv.ParseInt(version.Value, 10, 64)
	e := port.Entry{ID: id.Value, Version: v}
	if body, ok := item["body"].(*ddb.AttributeValueMemberS); ok {
		e.Body = json.RawMessage(body.Value)
	}
	return e, err
}

// Write updates related records in one transaction. Version zero requires a
// new record, and an update must match the version the caller read.
func (d Dynamo) Write(ctx context.Context, records ...port.Entry) error {
	items := make([]ddb.TransactWriteItem, 0, len(records))
	for _, r := range records {
		item := map[string]ddb.AttributeValue{"id": av(r.ID), "v": num(r.Version + 1), "body": av(string(r.Body))}
		// Omitting a schedule attribute removes the document from its sparse index.
		if !r.Due.IsZero() {
			item["schedule"], item["due"] = av("work"), num(r.Due.UnixMilli())
		}
		if !r.Renewal.IsZero() {
			item["renewal"], item["renewalDue"] = av("active"), num(r.Renewal.UnixMilli())
		}
		put := &ddb.Put{TableName: &d.Table, Item: item, ConditionExpression: aws.String("attribute_not_exists(id)")}
		if r.Version > 0 {
			put.ConditionExpression = aws.String("v = :version")
			put.ExpressionAttributeValues = map[string]ddb.AttributeValue{":version": num(r.Version)}
		}
		items = append(items, ddb.TransactWriteItem{Put: put})
	}
	_, err := d.Client.TransactWriteItems(ctx, &dynamodb.TransactWriteItemsInput{TransactItems: items})
	var cancelled *ddb.TransactionCanceledException
	if errors.As(err, &cancelled) {
		for _, reason := range cancelled.CancellationReasons {
			if aws.ToString(reason.Code) == "ConditionalCheckFailed" || aws.ToString(reason.Code) == "TransactionConflict" {
				return domain.ErrConflict
			}
		}
	}
	return err
}

// Ready finds candidates for publication. Workers still use a strong read and
// conditional writes because the index can lag behind document changes.
func (d Dynamo) Ready(ctx context.Context, now time.Time, limit int32) ([]port.Entry, error) {
	out, err := d.Client.Query(ctx, &dynamodb.QueryInput{
		TableName: &d.Table, IndexName: aws.String(dueIndex), Limit: &limit,
		KeyConditionExpression:    aws.String("schedule = :work AND due <= :now"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":work": av("work"), ":now": num(now.UnixMilli())},
	})
	if err != nil {
		return nil, err
	}
	entries := make([]port.Entry, 0, len(out.Items))
	for _, item := range out.Items {
		e, err := decodeEntry(item)
		if err != nil {
			return nil, err
		}
		entries = append(entries, e)
	}
	return entries, nil
}

// Renewals walks every page of the subscription index through the requested cutoff.
func (d Dynamo) Renewals(ctx context.Context, through time.Time) ([]port.Entry, error) {
	pages := dynamodb.NewQueryPaginator(d.Client, &dynamodb.QueryInput{
		TableName: &d.Table, IndexName: aws.String(renewalIndex),
		KeyConditionExpression:    aws.String("renewal = :active AND renewalDue <= :through"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":active": av("active"), ":through": num(through.UnixMilli())},
	})
	var entries []port.Entry
	for pages.HasMorePages() {
		page, err := pages.NextPage(ctx)
		if err != nil {
			return nil, err
		}
		for _, item := range page.Items {
			e, err := decodeEntry(item)
			if err != nil {
				return nil, err
			}
			entries = append(entries, e)
		}
	}
	return entries, nil
}

// Postpone delays republication without changing the business schedule. The
// version check protects work that a consumer or webhook has already changed.
func (d Dynamo) Postpone(ctx context.Context, e port.Entry, until time.Time) error {
	_, err := d.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: &d.Table, Key: map[string]ddb.AttributeValue{"id": av(e.ID)},
		ConditionExpression:       aws.String("v = :version AND attribute_exists(due)"),
		UpdateExpression:          aws.String("SET due = :due"),
		ExpressionAttributeValues: map[string]ddb.AttributeValue{":version": num(e.Version), ":due": num(until.UnixMilli())},
	})
	var conflict *ddb.ConditionalCheckFailedException
	if errors.As(err, &conflict) {
		return domain.ErrConflict
	}
	return err
}

// SQS implements the work queue using a standard queue that can redeliver messages.
type SQS struct {
	Client *sqs.Client
	URL    string
}

// Init provisions the queue with a visibility window longer than the worker's
// processing deadline so an in-flight delivery usually stays with one worker.
func (s *SQS) Init(ctx context.Context, name string) error {
	out, err := s.Client.CreateQueue(ctx, &sqs.CreateQueueInput{
		QueueName: &name, Attributes: map[string]string{"VisibilityTimeout": "30"},
	})
	if err == nil {
		s.URL = aws.ToString(out.QueueUrl)
	}
	return err
}

// Send publishes only the document ID to keep customer data out of queue messages.
func (s SQS) Send(ctx context.Context, id string) error {
	_, err := s.Client.SendMessage(ctx, &sqs.SendMessageInput{QueueUrl: &s.URL, MessageBody: &id})
	return err
}

// Receive long-polls for one delivery so idle workers avoid busy polling.
func (s SQS) Receive(ctx context.Context) ([]port.Delivery, error) {
	out, err := s.Client.ReceiveMessage(ctx, &sqs.ReceiveMessageInput{
		QueueUrl: &s.URL, WaitTimeSeconds: 5, MaxNumberOfMessages: 1,
	})
	if err != nil {
		return nil, err
	}
	deliveries := make([]port.Delivery, 0, len(out.Messages))
	for _, m := range out.Messages {
		deliveries = append(deliveries, port.Delivery{ID: aws.ToString(m.Body), Receipt: aws.ToString(m.ReceiptHandle)})
	}
	return deliveries, nil
}

// Delete acknowledges the specific delivery after its result or next step is durable.
func (s SQS) Delete(ctx context.Context, m port.Delivery) error {
	_, err := s.Client.DeleteMessage(ctx, &sqs.DeleteMessageInput{QueueUrl: &s.URL, ReceiptHandle: &m.Receipt})
	return err
}
