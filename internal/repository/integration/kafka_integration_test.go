//go:build integration

package integration

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/netip"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	dockcontainer "github.com/moby/moby/api/types/container"
	docknetwork "github.com/moby/moby/api/types/network"
	"github.com/pressly/goose/v3"
	"github.com/testcontainers/testcontainers-go"
	postgresmodule "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kgo"
	"go.uber.org/mock/gomock"

	"github.com/Znakous/template/internal/events/tripcommand"
	kafkainfra "github.com/Znakous/template/internal/infra/kafka"
	"github.com/Znakous/template/internal/infra/postgres/transaction"
	repoProcessed "github.com/Znakous/template/internal/repository/processedcommand"
	repoStatusHistory "github.com/Znakous/template/internal/repository/status_history"
	repoTrip "github.com/Znakous/template/internal/repository/trip"
	"github.com/Znakous/template/internal/telemetry"
	createuc "github.com/Znakous/template/internal/usecase/trip/create"
)

func startRedpanda(t *testing.T) (string, func()) {
	t.Helper()
	ctx := context.Background()
	container, err := testcontainers.Run(ctx, "docker.redpanda.com/redpandadata/redpanda:v24.3.10",
		testcontainers.WithExposedPorts("9092/tcp", "9644/tcp"),
		testcontainers.WithEnv(map[string]string{
			"REDPANDA_ADVERTISE_KAFKA_ADDRESS": "127.0.0.1",
		}),
		testcontainers.WithCmd(
			"redpanda", "start",
			"--smp=1", "--memory=1G", "--reserve-memory=0M", "--check=false",
			"--kafka-addr=0.0.0.0:9092",
			"--advertise-kafka-addr=127.0.0.1:19092",
		),
		testcontainers.WithHostConfigModifier(func(hostConfig *dockcontainer.HostConfig) {
			hostConfig.PortBindings = docknetwork.PortMap{
				docknetwork.MustParsePort("9092/tcp"): {
					{HostIP: netip.MustParseAddr("127.0.0.1"), HostPort: "19092"},
				},
			}
		}),
		testcontainers.WithWaitStrategy(wait.ForListeningPort("9092/tcp").WithStartupTimeout(60*time.Second)),
	)
	if err != nil {
		t.Fatalf("start Redpanda: %v", err)
	}
	return "127.0.0.1:19092", func() { _ = container.Terminate(context.Background()) }
}

func runMigrations(t *testing.T, pool *pgxpool.Pool) {
	t.Helper()
	db := stdlib.OpenDBFromPool(pool)
	defer db.Close()

	if err := goose.SetDialect("postgres"); err != nil {
		t.Fatalf("set migration dialect: %v", err)
	}

	migrationsDir := filepath.Join("..", "..", "..", "migrations")
	if err := goose.UpContext(context.Background(), db, migrationsDir); err != nil {
		t.Fatalf("run database migrations: %v", err)
	}
}

func startPostgres(t *testing.T, ctx context.Context) *pgxpool.Pool {
	t.Helper()
	container, err := postgresmodule.Run(ctx, "postgres:16-alpine",
		postgresmodule.WithDatabase("tripgo"),
		postgresmodule.WithUsername("tripgo"),
		postgresmodule.WithPassword("tripgo"),
		postgresmodule.BasicWaitStrategies(),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	t.Cleanup(func() { _ = container.Terminate(context.Background()) })

	databaseURL, err := container.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("PostgreSQL connection string: %v", err)
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect PostgreSQL: %v", err)
	}
	t.Cleanup(pool.Close)
	if err := pool.Ping(ctx); err != nil {
		t.Fatalf("PostgreSQL is not ready: %v", err)
	}
	runMigrations(t, pool)
	return pool
}

func createKafkaTopics(t *testing.T, ctx context.Context, broker string, topics ...string) {
	t.Helper()
	adminClient, err := kgo.NewClient(kgo.SeedBrokers(broker))
	if err != nil {
		t.Fatalf("create Kafka admin client: %v", err)
	}
	t.Cleanup(adminClient.Close)
	responses, err := kadm.NewClient(adminClient).CreateTopics(ctx, 1, 1, nil, topics...)
	if err != nil {
		t.Fatalf("create Kafka test topics: %v", err)
	}
	if err := responses.Error(); err != nil {
		t.Fatalf("create Kafka test topics: %v", err)
	}
}

func TestKafkaCommandCreatesTripIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	pool := startPostgres(t, ctx)

	broker, stopRedpanda := startRedpanda(t)
	t.Cleanup(stopRedpanda)

	const (
		topic    = "trip.commands.v1"
		dlqTopic = "trip.commands.v1.dlq"
	)
	createKafkaTopics(t, ctx, broker, topic, dlqTopic)

	var err error
	transactions := transaction.New(pool, 3*time.Second)
	trips := repoTrip.New(pool)
	history := repoStatusHistory.New(pool)
	processed := repoProcessed.New(pool)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctrl := gomock.NewController(t)
	createMetrics := NewMocktripCreateMetrics(ctrl)
	tripCreated := make(chan struct{}, 1)
	createMetrics.EXPECT().TripCreated(gomock.Any()).Times(1).Do(func(context.Context) {
		tripCreated <- struct{}{}
	})
	create := createuc.New(transactions, trips, history, nil, 3*time.Second, createMetrics, logger, processed)

	consumerMetrics, err := telemetry.NewKafkaMetrics()
	if err != nil {
		t.Fatalf("create Kafka metrics: %v", err)
	}
	dlqProducer, err := kafkainfra.NewProducer([]string{broker}, 2*time.Second, consumerMetrics)
	if err != nil {
		t.Fatalf("create DLQ producer: %v", err)
	}
	t.Cleanup(dlqProducer.Close)
	commandConsumer, err := kafkainfra.NewConsumer(
		[]string{broker}, topic, "trip-service-integration", 2, 2*time.Second, logger,
	)
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	t.Cleanup(func() { _ = commandConsumer.Close() })
	handler := tripcommand.NewConsumer(create, consumerMetrics)
	deadLetterPublisher := tripcommand.NewDeadLetterPublisher(
		dlqProducer,
		dlqTopic,
		logger,
		consumerMetrics,
	)
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	t.Cleanup(stopConsumer)
	done := make(chan error, 1)
	go func() {
		done <- commandConsumer.Run(consumerCtx, handler.Handle, deadLetterPublisher.Publish)
	}()

	commandID, userID, driverID := uuid.New(), uuid.New(), uuid.New()
	payload, err := json.Marshal(map[string]any{
		"command_id": commandID.String(), "user_id": userID.String(), "driver_id": driverID.String(),
		"start_point": map[string]float64{"latitude": 59.9398, "longitude": 30.3146},
		"end_point":   map[string]float64{"latitude": 59.929, "longitude": 30.3626},
		"price":       1450, "issued_at": time.Now().UTC().Format(time.RFC3339),
	})
	if err != nil {
		t.Fatal(err)
	}
	badPayload := []byte("{")
	for _, value := range [][]byte{badPayload, payload} {
		if err := dlqProducer.Publish(ctx, kafkainfra.Message{
			Topic: topic, Key: []byte(driverID.String()), Value: value,
			Headers: []kafkainfra.Header{{Key: "content-type", Value: []byte("application/json")}},
		}); err != nil {
			t.Fatalf("publish command: %v", err)
		}
	}

	select {
	case <-tripCreated:
	case <-ctx.Done():
		t.Fatalf("valid command after invalid message did not create a trip: %v", ctx.Err())
	}
	stopConsumer()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stop Kafka consumer: %v", err)
		}
	case <-ctx.Done():
		t.Fatalf("wait for Kafka consumer shutdown: %v", ctx.Err())
	}
	var count int
	if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM trips WHERE driver_id = $1`, driverID).Scan(&count); err != nil {
		t.Fatalf("count created trips: %v", err)
	}
	if count != 1 {
		t.Fatalf("created trips = %d, want 1", count)
	}

	dlqReader, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{
			dlqTopic: {0: kgo.NewOffset().AtStart()},
		}),
	)
	if err != nil {
		t.Fatalf("create DLQ reader: %v", err)
	}
	defer dlqReader.Close()
	dlqCtx, cancelDLQ := context.WithTimeout(ctx, 10*time.Second)
	defer cancelDLQ()
	fetches := dlqReader.PollFetches(dlqCtx)
	if err := fetches.Err(); err != nil {
		t.Fatalf("read DLQ message: %v", err)
	}
	records := fetches.Records()
	if len(records) == 0 {
		t.Fatal("no DLQ record returned")
	}
	dlqMessage := records[0]
	headers := make(map[string]string, len(dlqMessage.Headers))
	for _, header := range dlqMessage.Headers {
		headers[header.Key] = string(header.Value)
	}
	if dlqMessage.Topic != dlqTopic || string(dlqMessage.Key) != driverID.String() ||
		string(dlqMessage.Value) != string(badPayload) ||
		headers["content-type"] != "application/json" ||
		headers["dlq.reason"] == "" || headers["dlq.error"] == "" ||
		headers["dlq.original_topic"] != topic || headers["dlq.original_partition"] == "" ||
		headers["dlq.original_offset"] == "" || headers["dlq.occurred_at"] == "" {
		t.Fatalf("unexpected DLQ message: %+v headers=%v", dlqMessage, headers)
	}
}
