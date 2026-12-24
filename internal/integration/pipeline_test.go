package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/segmentio/kafka-go"
	"github.com/shopspring/decimal"
	"github.com/testcontainers/testcontainers-go"
	tckafka "github.com/testcontainers/testcontainers-go/modules/kafka"
	"github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"

	"github.com/narditech/market-events-go/internal/archive"
	"github.com/narditech/market-events-go/internal/consume"
	"github.com/narditech/market-events-go/internal/dbschema"
	"github.com/narditech/market-events-go/internal/event"
	"github.com/narditech/market-events-go/internal/kafkatopic"
	"github.com/narditech/market-events-go/internal/store"
)

var (
	pgDSN   string
	brokers []string
)

func TestMain(m *testing.M) {
	code := runTests(m)
	os.Exit(code)
}

func runTests(m *testing.M) int {
	ctx, cancel := context.WithTimeout(context.Background(), 4*time.Minute)
	defer cancel()

	pg, err := postgres.Run(ctx,
		"postgres:16-alpine",
		postgres.WithDatabase("market"),
		postgres.WithUsername("nardi"),
		postgres.WithPassword("nardi"),
		postgres.BasicWaitStrategies(),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres container: %v\n", err)
		return 1
	}
	defer func() { _ = pg.Terminate(context.Background()) }()

	kafkaContainer, err := tckafka.Run(ctx,
		"confluentinc/confluent-local:7.5.0",
		tckafka.WithClusterID("nardi-tech-lab"),
	)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kafka container: %v\n", err)
		return 1
	}
	defer func() { _ = kafkaContainer.Terminate(context.Background()) }()

	pgDSN, err = pg.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		fmt.Fprintf(os.Stderr, "postgres dsn: %v\n", err)
		return 1
	}
	brokers, err = kafkaContainer.Brokers(ctx)
	if err != nil {
		fmt.Fprintf(os.Stderr, "kafka brokers: %v\n", err)
		return 1
	}
	if err := dbschema.Up(pgDSN); err != nil {
		fmt.Fprintf(os.Stderr, "migrate: %v\n", err)
		return 1
	}
	return m.Run()
}

func TestMigrationIsIdempotent(t *testing.T) {
	if err := dbschema.Up(pgDSN); err != nil {
		t.Fatal(err)
	}
}

func TestConsumerPipeline(t *testing.T) {
	ctx := context.Background()
	pool := newPool(t, ctx)
	truncate(t, ctx, pool)
	st := store.New(pool)

	topic := "market.events.it"
	if err := kafkatopic.Ensure(ctx, brokers, topic); err != nil {
		t.Fatal(err)
	}
	events := pipelineEvents()
	writer := &kafka.Writer{
		Addr:                   kafka.TCP(brokers...),
		Topic:                  topic,
		Balancer:               &kafka.Hash{},
		RequiredAcks:           kafka.RequireOne,
		AllowAutoTopicCreation: true,
		BatchSize:              1,
		BatchTimeout:           10 * time.Millisecond,
	}
	for _, ev := range events {
		body, err := json.Marshal(ev.event)
		if err != nil {
			t.Fatal(err)
		}
		if ev.raw != nil {
			body = ev.raw
		}
		if err := writer.WriteMessages(ctx, kafka.Message{Key: []byte("NRD"), Value: body}); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:        brokers,
		Topic:          topic,
		GroupID:        "it-pipeline",
		MinBytes:       1,
		MaxBytes:       1e6,
		MaxWait:        200 * time.Millisecond,
		StartOffset:    kafka.FirstOffset,
		CommitInterval: 0,
	})
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	runCtx, cancel := context.WithCancel(ctx)
	errCh := make(chan error, 1)
	go func() {
		errCh <- (&consume.Loop{
			Reader: reader,
			Handle: consume.NewHandler(st, log),
			Log:    log,
		}).Run(runCtx)
	}()

	deadline := time.Now().Add(90 * time.Second)
	var audit int
	for time.Now().Before(deadline) {
		var err error
		audit, err = st.CountAudit(ctx)
		if err != nil {
			cancel()
			t.Fatal(err)
		}
		if audit >= 6 {
			break
		}
		time.Sleep(200 * time.Millisecond)
	}
	cancel()
	select {
	case err := <-errCh:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("consumer did not stop")
	}
	if err := reader.Close(); err != nil {
		t.Fatal(err)
	}
	if audit != 6 {
		t.Fatalf("audit rows = %d, want 6", audit)
	}

	assertCount(t, ctx, st.CountLedger, 5)
	assertCount(t, ctx, st.CountPriceTicks, 1)
	assertCount(t, ctx, st.CountPendingOutbox, 6)
	assertPosition(t, ctx, st, "BOOK-NORTH", "NRD-ALPHA", "10", "115", "100")
	assertPosition(t, ctx, st, "BOOK-SOUTH", "NRD-BETA", "4", "50", "0")

	upload := &memUpload{}
	flusher := &archive.Flusher{Store: st, Upload: upload, BatchSize: 20, Log: log}
	if err := flusher.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(upload.objs) != 1 {
		t.Fatalf("archive objects = %d, want 1 (%v)", len(upload.objs), upload.keys)
	}
	var body []byte
	for _, value := range upload.objs {
		body = value
	}
	lines := strings.Split(strings.TrimSpace(string(body)), "\n")
	if len(lines) != 6 {
		t.Fatalf("jsonl lines = %d", len(lines))
	}
	if !strings.Contains(string(body), "fill-0001") || strings.Count(string(body), "fill-0001") != 1 {
		t.Fatalf("duplicate leaked into archive: %s", body)
	}
	assertCount(t, ctx, st.CountDeliveries, 6)
	assertCount(t, ctx, st.CountPendingOutbox, 0)
	if err := flusher.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	if len(upload.objs) != 1 {
		t.Fatalf("second flush wrote another object: %v", upload.keys)
	}
}

func TestArchiveUploadToLocalStack(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	container, err := testcontainers.GenericContainer(ctx, testcontainers.GenericContainerRequest{
		ContainerRequest: testcontainers.ContainerRequest{
			Image:        "localstack/localstack:4.4",
			ExposedPorts: []string{"4566/tcp"},
			Env: map[string]string{
				"SERVICES":           "s3",
				"AWS_DEFAULT_REGION": "us-east-1",
			},
			WaitingFor: wait.ForHTTP("/_localstack/health").WithPort("4566/tcp").WithStartupTimeout(90 * time.Second),
		},
		Started: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })

	host, err := container.Host(ctx)
	if err != nil {
		t.Fatal(err)
	}
	port, err := container.MappedPort(ctx, "4566/tcp")
	if err != nil {
		t.Fatal(err)
	}
	endpoint := "http://" + host + ":" + port.Port()
	client, err := archive.NewClient(ctx, archive.ClientConfig{
		Region:    "us-east-1",
		Endpoint:  endpoint,
		AccessKey: "test",
		SecretKey: "test",
	})
	if err != nil {
		t.Fatal(err)
	}
	const bucket = "nardi-tech-lab-archive"
	if _, err := client.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)}); err != nil {
		t.Fatal(err)
	}

	pool := newPool(t, ctx)
	truncate(t, ctx, pool)
	st := store.New(pool)
	occurred := time.Now().UTC().Add(-time.Minute)
	_, err = st.Record(ctx, event.Event{
		ID:         "fill-local-1",
		Type:       event.TypeTradeFill,
		OccurredAt: occurred,
		Instrument: "NRD-GAMMA",
		AccountID:  "BOOK-NORTH",
		Side:       event.SideBuy,
		Quantity:   "3",
		Price:      "12.5",
	})
	if err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	flusher := &archive.Flusher{
		Store:     st,
		Upload:    archive.BucketUploader{Client: client, Bucket: bucket},
		BatchSize: 10,
		Log:       log,
	}
	if err := flusher.Flush(ctx); err != nil {
		t.Fatal(err)
	}
	pending, err := st.CountPendingOutbox(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if pending != 0 {
		t.Fatalf("pending = %d", pending)
	}

	listed, err := client.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: aws.String(bucket), Prefix: aws.String("archives/")})
	if err != nil {
		t.Fatal(err)
	}
	if len(listed.Contents) != 1 || listed.Contents[0].Key == nil {
		t.Fatalf("listed = %+v", listed.Contents)
	}
	obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: listed.Contents[0].Key})
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(obj.Body)
	closeErr := obj.Body.Close()
	if err != nil {
		t.Fatal(err)
	}
	if closeErr != nil {
		t.Fatal(closeErr)
	}
	if !strings.Contains(string(body), "fill-local-1") {
		t.Fatalf("object body = %s", body)
	}
}

type published struct {
	event event.Event
	raw   []byte
}

func pipelineEvents() []published {
	at := time.Date(2024, 6, 1, 15, 0, 0, 0, time.UTC)
	buy := func(id, account, instrument, qty, price string) event.Event {
		return event.Event{
			ID: id, Type: event.TypeTradeFill, OccurredAt: at, Instrument: instrument,
			AccountID: account, Side: event.SideBuy, Quantity: qty, Price: price,
		}
	}
	sell := func(id, account, instrument, qty, price string) event.Event {
		return event.Event{
			ID: id, Type: event.TypeTradeFill, OccurredAt: at, Instrument: instrument,
			AccountID: account, Side: event.SideSell, Quantity: qty, Price: price,
		}
	}
	return []published{
		{event: buy("fill-0001", "BOOK-NORTH", "NRD-ALPHA", "10", "100")},
		{event: buy("fill-0002", "BOOK-NORTH", "NRD-ALPHA", "10", "130")},
		{event: buy("fill-0001", "BOOK-NORTH", "NRD-ALPHA", "10", "100")},
		{event: sell("fill-0003", "BOOK-NORTH", "NRD-ALPHA", "5", "140")},
		{raw: []byte("{")},
		{event: event.Event{ID: "tick-0001", Type: event.TypePriceTick, OccurredAt: at, Instrument: "NRD-ALPHA", Price: "101.50"}},
		{event: buy("fill-0004", "BOOK-SOUTH", "NRD-BETA", "4", "50")},
		{event: event.Event{
			ID: "adj-000001", Type: event.TypePositionUpdate, OccurredAt: at, Instrument: "NRD-ALPHA",
			AccountID: "BOOK-NORTH", Side: event.SideSell, Quantity: "5", Price: "110", Reason: event.ReasonCorrection,
		}},
	}
}

func newPool(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	pool, err := pgxpool.New(ctx, pgDSN)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)
	return pool
}

func truncate(t *testing.T, ctx context.Context, pool *pgxpool.Pool) {
	t.Helper()
	_, err := pool.Exec(ctx, `
		TRUNCATE TABLE
			archive_claims,
			archive_deliveries,
			archive_outbox,
			position_ledger,
			price_ticks,
			audit_trail,
			positions
		RESTART IDENTITY
	`)
	if err != nil {
		t.Fatal(err)
	}
}

func assertCount(t *testing.T, ctx context.Context, fn func(context.Context) (int, error), want int) {
	t.Helper()
	got, err := fn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got != want {
		t.Fatalf("count = %d, want %d", got, want)
	}
}

func assertPosition(t *testing.T, ctx context.Context, st *store.Store, account, instrument, qty, avg, pnl string) {
	t.Helper()
	got, ok, err := st.Position(ctx, account, instrument)
	if err != nil {
		t.Fatal(err)
	}
	if !ok {
		t.Fatalf("missing position %s %s", account, instrument)
	}
	if !got.Quantity.Equal(decimal.RequireFromString(qty)) ||
		!got.AveragePrice.Equal(decimal.RequireFromString(avg)) ||
		!got.RealizedPnL.Equal(decimal.RequireFromString(pnl)) {
		t.Fatalf("%s %s = qty %s avg %s pnl %s", account, instrument, got.Quantity, got.AveragePrice, got.RealizedPnL)
	}
}

type memUpload struct {
	mu   sync.Mutex
	objs map[string][]byte
	keys []string
}

func (m *memUpload) Upload(_ context.Context, key string, body []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.objs == nil {
		m.objs = map[string][]byte{}
	}
	m.objs[key] = append([]byte(nil), body...)
	m.keys = append(m.keys, key)
	return nil
}
