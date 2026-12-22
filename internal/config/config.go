package config

import (
	"fmt"
	"log/slog"
	"math"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	HTTPAddr                string
	GRPCAddr                string
	HTTPReadTimeout         time.Duration
	HTTPReadHeaderTimeout   time.Duration
	HTTPWriteTimeout        time.Duration
	HTTPIdleTimeout         time.Duration
	LogLevel                slog.Level
	ShutdownTimeout         time.Duration
	DatabaseURL             string
	DatabaseMaxConns        int32
	DatabaseMinConns        int32
	DatabaseMaxConnLifetime time.Duration
	DatabaseConnectTimeout  time.Duration
	DatabaseQueryTimeout    time.Duration
	PositionCheckInterval   time.Duration
	PositionStaleAfter      time.Duration
	PositionWorkers         int
	PositionQueueSize       int
	PushTransport           string
	PushHTTPURL             string
	PushGRPCAddr            string
	PushRequestTimeout      time.Duration
	PushRetryMaxAttempts    int
	PushBackoffInitial      time.Duration
	PushBackoffMax          time.Duration
	PushBackoffMultiplier   float64
	PushBackoffJitter       float64
	PushRateLimitRPS        float64
	PushRateLimitBurst      int
	PushCircuitBreaker      CircuitBreakerConfig
	CacheTTL                time.Duration
	CacheMaxEntries         int
	CacheShards             int
	WSWriteTimeout          time.Duration
	WSPingInterval          time.Duration
	WSClientBufferSize      int
	OutboxPollInterval      time.Duration
	OutboxBatchSize         int
	BrokerBrokers           []string
	TripEventsTopic         string
	TripCommandsTopic       string
	TripCommandsDLQTopic    string
	ConsumerGroup           string
	CommandConsumerWorkers  int
	BrokerRequestTimeout    time.Duration

	OTELServiceName          string
	OTELExporterOTLPEndpoint string
	OTELExporterOTLPProtocol string
	OTLPTracesSampler        string
}

type CircuitBreakerConfig struct {
	FailureThreshold int
	OpenTimeout      time.Duration
	SuccessThreshold int
}

func Load() (Config, error) {
	var cfg Config
	for _, load := range []func(*Config) error{
		loadHTTPConfig,
		loadCoreConfig,
		loadPositionConfig,
		loadPushConfig,
		loadCacheConfig,
		loadWebSocketConfig,
		loadOutboxConfig,
		loadBrokerConfig,
		loadTelemetryConfig,
	} {
		if err := load(&cfg); err != nil {
			return Config{}, err
		}
	}

	return cfg, nil
}

func loadHTTPConfig(cfg *Config) error {
	var err error
	if cfg.HTTPAddr, err = required("HTTP_ADDR"); err != nil {
		return err
	}
	if cfg.GRPCAddr, err = required("GRPC_ADDR"); err != nil {
		return err
	}
	if cfg.HTTPReadTimeout, err = requiredDuration("HTTP_READ_TIMEOUT"); err != nil {
		return err
	}
	if cfg.HTTPReadHeaderTimeout, err = requiredDuration("HTTP_READ_HEADER_TIMEOUT"); err != nil {
		return err
	}
	if cfg.HTTPWriteTimeout, err = requiredDuration("HTTP_WRITE_TIMEOUT"); err != nil {
		return err
	}
	if cfg.HTTPIdleTimeout, err = requiredDuration("HTTP_IDLE_TIMEOUT"); err != nil {
		return err
	}
	return nil
}

func loadCoreConfig(cfg *Config) error {
	var err error
	if cfg.DatabaseURL, err = required("DATABASE_URL"); err != nil {
		return err
	}
	if cfg.LogLevel, err = logLevel(); err != nil {
		return err
	}
	if cfg.ShutdownTimeout, err = requiredDuration("SHUTDOWN_TIMEOUT"); err != nil {
		return err
	}
	if cfg.DatabaseMaxConns, err = requiredInt32("DATABASE_MAX_CONNS"); err != nil {
		return err
	}
	if cfg.DatabaseMinConns, err = requiredInt32("DATABASE_MIN_CONNS"); err != nil {
		return err
	}
	if cfg.DatabaseMaxConnLifetime, err = requiredDuration("DATABASE_MAX_CONN_LIFETIME"); err != nil {
		return err
	}
	if cfg.DatabaseConnectTimeout, err = requiredDuration("DATABASE_CONNECT_TIMEOUT"); err != nil {
		return err
	}
	if cfg.DatabaseQueryTimeout, err = requiredDuration("DATABASE_QUERY_TIMEOUT"); err != nil {
		return err
	}
	return nil
}

func loadPositionConfig(cfg *Config) error {
	var err error
	if cfg.PositionCheckInterval, err = requiredDuration("POSITION_CHECK_INTERVAL"); err != nil {
		return err
	}
	if cfg.PositionStaleAfter, err = requiredDuration("POSITION_STALE_AFTER"); err != nil {
		return err
	}
	if cfg.PositionWorkers, err = requiredPositiveInt("POSITION_WORKERS"); err != nil {
		return err
	}
	if cfg.PositionQueueSize, err = requiredPositiveInt("POSITION_QUEUE_SIZE"); err != nil {
		return err
	}
	return nil
}

func loadPushConfig(cfg *Config) error {
	var err error
	cfg.PushTransport = strings.ToLower(optional("PUSH_TRANSPORT", "http"))
	switch cfg.PushTransport {
	case "http":
		if cfg.PushHTTPURL, err = required("PUSH_HTTP_URL"); err != nil {
			return err
		}
	case "grpc":
		if cfg.PushGRPCAddr, err = required("PUSH_GRPC_ADDR"); err != nil {
			return err
		}
	default:
		return fmt.Errorf("PUSH_TRANSPORT must be http or grpc")
	}
	if cfg.PushRequestTimeout, err = requiredDuration("PUSH_REQUEST_TIMEOUT"); err != nil {
		return err
	}
	if cfg.PushRetryMaxAttempts, err = requiredPositiveInt("PUSH_RETRY_MAX_ATTEMPTS"); err != nil {
		return err
	}
	if cfg.PushBackoffInitial, err = requiredDuration("PUSH_BACKOFF_INITIAL"); err != nil {
		return err
	}
	if cfg.PushBackoffMax, err = requiredDuration("PUSH_BACKOFF_MAX"); err != nil {
		return err
	}
	if cfg.PushBackoffInitial > cfg.PushBackoffMax {
		return fmt.Errorf("PUSH_BACKOFF_INITIAL must not exceed PUSH_BACKOFF_MAX")
	}
	if cfg.PushBackoffMultiplier, err = requiredPositiveFloat("PUSH_BACKOFF_MULTIPLIER"); err != nil {
		return err
	}
	if cfg.PushBackoffMultiplier < 1 {
		return fmt.Errorf("PUSH_BACKOFF_MULTIPLIER must be at least 1")
	}
	if cfg.PushBackoffJitter, err = requiredFloatInRange("PUSH_BACKOFF_JITTER", 0, 1); err != nil {
		return err
	}
	if cfg.PushBackoffJitter == 0 {
		return fmt.Errorf("PUSH_BACKOFF_JITTER must be greater than 0")
	}
	if cfg.PushRateLimitRPS, err = requiredPositiveFloat("PUSH_RATE_LIMIT_RPS"); err != nil {
		return err
	}
	if cfg.PushRateLimitBurst, err = requiredPositiveInt("PUSH_RATE_LIMIT_BURST"); err != nil {
		return err
	}
	if cfg.PushCircuitBreaker.FailureThreshold, err = optionalPositiveInt("PUSH_CIRCUIT_BREAKER_FAILURE_THRESHOLD", 5); err != nil {
		return err
	}
	if cfg.PushCircuitBreaker.OpenTimeout, err = optionalDuration("PUSH_CIRCUIT_BREAKER_OPEN_TIMEOUT", 30*time.Second); err != nil {
		return err
	}
	if cfg.PushCircuitBreaker.SuccessThreshold, err = optionalPositiveInt("PUSH_CIRCUIT_BREAKER_SUCCESS_THRESHOLD", 2); err != nil {
		return err
	}
	return nil
}

func loadCacheConfig(cfg *Config) error {
	var err error
	if cfg.CacheTTL, err = requiredDuration("CACHE_TTL"); err != nil {
		return err
	}
	if cfg.CacheMaxEntries, err = requiredPositiveInt("CACHE_MAX_ENTRIES"); err != nil {
		return err
	}
	if cfg.CacheShards, err = requiredPositiveInt("CACHE_SHARDS"); err != nil {
		return err
	}
	if cfg.CacheMaxEntries < cfg.CacheShards {
		return fmt.Errorf("CACHE_MAX_ENTRIES must be at least CACHE_SHARDS")
	}
	return nil
}

func loadWebSocketConfig(cfg *Config) error {
	var err error
	if cfg.WSWriteTimeout, err = requiredDuration("WS_WRITE_TIMEOUT"); err != nil {
		return err
	}
	if cfg.WSPingInterval, err = requiredDuration("WS_PING_INTERVAL"); err != nil {
		return err
	}
	if cfg.WSClientBufferSize, err = requiredPositiveInt("WS_CLIENT_BUFFER_SIZE"); err != nil {
		return err
	}
	return nil
}

func loadOutboxConfig(cfg *Config) error {
	var err error
	if cfg.OutboxPollInterval, err = requiredDuration("OUTBOX_POLL_INTERVAL"); err != nil {
		return err
	}
	if cfg.OutboxBatchSize, err = requiredPositiveInt("OUTBOX_BATCH_SIZE"); err != nil {
		return err
	}
	return nil
}

func loadBrokerConfig(cfg *Config) error {
	var err error
	cfg.BrokerBrokers = strings.Split(optional("BROKER_BROKERS", ""), ",")
	for i := range cfg.BrokerBrokers {
		cfg.BrokerBrokers[i] = strings.TrimSpace(cfg.BrokerBrokers[i])
	}
	if len(cfg.BrokerBrokers) == 1 && cfg.BrokerBrokers[0] == "" {
		return fmt.Errorf("BROKER_BROKERS is required")
	}
	for _, broker := range cfg.BrokerBrokers {
		if broker == "" {
			return fmt.Errorf("BROKER_BROKERS must not contain empty addresses")
		}
	}
	if cfg.TripEventsTopic, err = required("TRIP_EVENTS_TOPIC"); err != nil {
		return err
	}
	if cfg.TripCommandsTopic, err = required("TRIP_COMMANDS_TOPIC"); err != nil {
		return err
	}
	if cfg.TripCommandsDLQTopic, err = required("TRIP_COMMANDS_DLQ_TOPIC"); err != nil {
		return err
	}
	if cfg.ConsumerGroup, err = required("CONSUMER_GROUP"); err != nil {
		return err
	}
	if cfg.BrokerRequestTimeout, err = optionalDuration("BROKER_REQUEST_TIMEOUT", 2*time.Second); err != nil {
		return err
	}
	cfg.CommandConsumerWorkers = 4
	if value := strings.TrimSpace(os.Getenv("COMMAND_CONSUMER_WORKERS")); value != "" {
		cfg.CommandConsumerWorkers, err = strconv.Atoi(value)
		if err != nil || cfg.CommandConsumerWorkers <= 0 {
			return fmt.Errorf("COMMAND_CONSUMER_WORKERS must be a positive integer")
		}
	}
	if cfg.DatabaseMaxConns <= 0 || cfg.DatabaseMinConns < 0 || cfg.DatabaseMinConns > cfg.DatabaseMaxConns {
		return fmt.Errorf("DATABASE_MIN_CONNS must be non-negative and no greater than DATABASE_MAX_CONNS")
	}
	return nil
}

func loadTelemetryConfig(cfg *Config) error {
	cfg.OTELServiceName = optional("OTEL_SERVICE_NAME", "trip-service")
	cfg.OTELExporterOTLPEndpoint = optional("OTEL_EXPORTER_OTLP_ENDPOINT", "http://localhost:4318")
	cfg.OTELExporterOTLPProtocol = optional("OTEL_EXPORTER_OTLP_PROTOCOL", "http/protobuf")
	cfg.OTLPTracesSampler = optional("OTEL_TRACES_SAMPLER", "parentbased_always_on")
	return nil
}

func optional(name, fallback string) string {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback
	}
	return value
}

func required(name string) (string, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return "", fmt.Errorf("%s is required", name)
	}
	return value, nil
}

func requiredDuration(name string) (time.Duration, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	parsed, err := time.ParseDuration(value)
	if err != nil {
		return 0, err
	}
	if parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive duration", name)
	}
	return parsed, nil
}

func optionalDuration(name string, fallback time.Duration) (time.Duration, error) {
	if strings.TrimSpace(os.Getenv(name)) == "" {
		return fallback, nil
	}
	return requiredDuration(name)
}

func optionalPositiveInt(name string, fallback int) (int, error) {
	value := strings.TrimSpace(os.Getenv(name))
	if value == "" {
		return fallback, nil
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func requiredInt32(name string) (int32, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	parsed, err := strconv.ParseInt(value, 10, 32)
	if err != nil {
		return 0, fmt.Errorf("%s must be an integer", name)
	}
	return int32(parsed), nil
}

func requiredPositiveInt(name string) (int, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	parsed, err := strconv.Atoi(value)
	if err != nil || parsed <= 0 {
		return 0, fmt.Errorf("%s must be a positive integer", name)
	}
	return parsed, nil
}

func requiredPositiveFloat(name string) (float64, error) {
	value, err := required(name)
	if err != nil {
		return 0.0, err
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || parsed <= 0 || math.IsNaN(parsed) || math.IsInf(parsed, 0) {
		return 0, fmt.Errorf("%s must be a positive finite number", name)
	}
	return parsed, nil
}

func requiredFloatInRange(name string, min, max float64) (float64, error) {
	value, err := required(name)
	if err != nil {
		return 0, err
	}
	parsed, err := strconv.ParseFloat(value, 64)
	if err != nil || math.IsNaN(parsed) || math.IsInf(parsed, 0) || parsed < min || parsed > max {
		return 0, fmt.Errorf("%s must be between %g and %g", name, min, max)
	}
	return parsed, nil
}

func logLevel() (slog.Level, error) {
	value, err := required("LOG_LEVEL")
	if err != nil {
		return 0, err
	}
	switch strings.ToLower(value) {
	case "debug":
		return slog.LevelDebug, nil
	case "info":
		return slog.LevelInfo, nil
	case "warn":
		return slog.LevelWarn, nil
	case "error":
		return slog.LevelError, nil
	default:
		return 0, fmt.Errorf("LOG_LEVEL must be debug, info, warn, or error")
	}
}
