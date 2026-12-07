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
	kafkago "github.com/segmentio/kafka-go"
	"github.com/testcontainers/testcontainers-go"
	postgresmodule "github.com/testcontainers/testcontainers-go/modules/postgres"
	"github.com/testcontainers/testcontainers-go/wait"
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

func TestKafkaCommandCreatesTripIntegration(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	postgresContainer, err := postgresmodule.Run(ctx, "postgres:16-alpine",
		postgresmodule.WithDatabase("tripgo"),
		postgresmodule.WithUsername("tripgo"),
		postgresmodule.WithPassword("tripgo"),
	)
	if err != nil {
		t.Fatalf("start PostgreSQL: %v", err)
	}
	t.Cleanup(func() { _ = postgresContainer.Terminate(context.Background()) })
	databaseURL, err := postgresContainer.ConnectionString(ctx, "sslmode=disable")
	if err != nil {
		t.Fatalf("PostgreSQL connection string: %v", err)
	}
	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		t.Fatalf("connect PostgreSQL: %v", err)
	}
	t.Cleanup(pool.Close)
	ready := false
	for deadline := time.Now().Add(30 * time.Second); time.Now().Before(deadline); time.Sleep(100 * time.Millisecond) {
		if err := pool.Ping(ctx); err == nil {
			ready = true
			break
		}
	}
	if !ready {
		t.Fatal("PostgreSQL did not become ready")
	}
	runMigrations(t, pool)

	broker, stopRedpanda := startRedpanda(t)
	t.Cleanup(stopRedpanda)

	const topic = "trip.commands.v1"
	conn, err := kafkago.DialLeader(ctx, "tcp", broker, topic, 0)
	if err == nil {
		_ = conn.Close()
	} else {
		conn, dialErr := kafkago.DialContext(ctx, "tcp", broker)
		if dialErr != nil {
			t.Fatalf("dial Kafka: %v", dialErr)
		}
		_ = conn.Close()
	}

	transactions := transaction.New(pool, 3*time.Second)
	trips := repoTrip.New(pool)
	history := repoStatusHistory.New(pool)
	processed := repoProcessed.New(pool)
	logger := slog.New(slog.NewJSONHandler(os.Stdout, nil))
	ctrl := gomock.NewController(t)
	createMetrics := NewMocktripCreateMetrics(ctrl)
	createMetrics.EXPECT().TripCreated(gomock.Any()).Times(1)
	create := createuc.New(transactions, trips, history, nil, 3*time.Second, createMetrics, logger, processed)

	consumerMetrics, err := telemetry.NewKafkaMetrics()
	if err != nil {
		t.Fatalf("create Kafka metrics: %v", err)
	}
	commandConsumer, err := kafkainfra.NewConsumer([]string{broker}, topic, "trip-service-integration", 2, consumerMetrics)
	if err != nil {
		t.Fatalf("create consumer: %v", err)
	}
	t.Cleanup(func() { _ = commandConsumer.Close() })
	handler := tripcommand.NewConsumer(create, consumerMetrics)
	consumerCtx, stopConsumer := context.WithCancel(ctx)
	t.Cleanup(stopConsumer)
	done := make(chan error, 1)
	go func() {
		done <- commandConsumer.Run(consumerCtx, handler.Handle, nil)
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
	writer := &kafkago.Writer{Addr: kafkago.TCP(broker), Topic: topic, RequiredAcks: kafkago.RequireAll}
	if err := writer.WriteMessages(ctx, kafkago.Message{
		Key: []byte(driverID.String()), Value: payload,
		Headers: []kafkago.Header{{Key: "content-type", Value: []byte("application/json")}},
	}); err != nil {
		t.Fatalf("publish command: %v", err)
	}
	_ = writer.Close()

	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		var count int
		if err := pool.QueryRow(ctx, `SELECT COUNT(*) FROM trips WHERE driver_id = $1`, driverID).Scan(&count); err == nil && count == 1 {
			stopConsumer()
			select {
			case <-done:
			case <-time.After(5 * time.Second):
			}
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	stopConsumer()
	t.Fatal("trip was not created from Kafka command")
}
