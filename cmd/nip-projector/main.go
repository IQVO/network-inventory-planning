// Command nip-projector is the WRITER of the network-inventory-planning
// analytics read side (ADR 0009). It consumes the analytics topic
// (warehouse.network-inventory-planning.analytics) under a fixed, env-supplied
// consumer group, projects each saga-health event (TransferStateAdvanced,
// TransferStuckDetected, RebalanceRunCompleted) into the ANALYTICAL database
// (a separate database, own migrations) and serves only /healthz and /readyz
// on an admin port. It is the only writer of that database; the read-only
// reports binary is cmd/nip-reports.
//
// It never touches the OLTP database. Kafka is dialled lazily (the reader
// connects inside its first fetch), so a broker outage at boot does not crash
// the process; the analytical database dial and migrations are retried
// through internal/bootretry because the first outbound connection of an
// Istio-injected pod is reset ~10s after start.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/go-chi/chi/v5/middleware"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/riandyrn/otelchi"
	otelchimetric "github.com/riandyrn/otelchi/metric"

	inboundhttp "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/http"
	inboundkafka "github.com/claudioed/network-inventory-planning/internal/adapters/inbound/kafka"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/analyticsstore"
	outboundkafka "github.com/claudioed/network-inventory-planning/internal/adapters/outbound/kafka"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/postgres"
	"github.com/claudioed/network-inventory-planning/internal/adapters/outbound/telemetry"
	"github.com/claudioed/network-inventory-planning/internal/bootretry"
)

const (
	// shutdownTimeout bounds the admin server drain and the wait for the
	// consumer loop to commit/dead-letter the message it was handling.
	shutdownTimeout = 10 * time.Second

	// defaultConsumerGroup is the projector's fixed group when
	// ANALYTICS_CONSUMER_GROUP is unset (the chart always sets it): the fleet
	// charter's `<ctx>-analytics` naming. It is distinct from every OLTP
	// consumer group of this service.
	defaultConsumerGroup = "network-inventory-planning-analytics"

	// defaultMigrationsPath is the analytical migrations directory relative
	// to the repo root / the image's /app.
	defaultMigrationsPath = "analytics/migrations"

	// defaultServiceName labels this binary's spans and metrics (distinct
	// from the OLTP API's DefaultServiceName), overridable via
	// OTEL_SERVICE_NAME.
	defaultServiceName = "network-inventory-planning-projector"
)

// config is the projector's environment.
type config struct {
	analyticsURL   string
	brokers        []string
	group          string
	migrationsPath string
	adminAddr      string
	logLevel       string
}

var (
	errMissingAnalyticsURL = errors.New("ANALYTICS_DATABASE_URL is required: the projector writes only to the analytical database")
	errMissingBrokers      = errors.New("KAFKA_BROKERS is required: the projector consumes the analytics topic")
)

// loadConfig reads the environment through getenv (os.Getenv in main).
func loadConfig(getenv func(string) string) (config, error) {
	or := func(key, fallback string) string {
		if v := getenv(key); v != "" {
			return v
		}
		return fallback
	}
	c := config{
		analyticsURL:   getenv("ANALYTICS_DATABASE_URL"),
		group:          or("ANALYTICS_CONSUMER_GROUP", defaultConsumerGroup),
		migrationsPath: or("ANALYTICS_MIGRATIONS_PATH", defaultMigrationsPath),
		adminAddr:      or("ADMIN_ADDR", ":8091"),
		logLevel:       or("LOG_LEVEL", "info"),
	}
	if c.analyticsURL == "" {
		return config{}, errMissingAnalyticsURL
	}
	for _, b := range strings.Split(getenv("KAFKA_BROKERS"), ",") {
		if b = strings.TrimSpace(b); b != "" {
			c.brokers = append(c.brokers, b)
		}
	}
	if len(c.brokers) == 0 {
		return config{}, errMissingBrokers
	}
	return c, nil
}

func main() {
	if err := run(); err != nil {
		slog.Error("nip-projector exited with error", "error", err)
		os.Exit(1)
	}
}

func run() error {
	cfg, err := loadConfig(os.Getenv)
	if err != nil {
		return err
	}
	logger := newLogger(cfg.logLevel)
	slog.SetDefault(logger)

	serviceName := getenv("OTEL_SERVICE_NAME", defaultServiceName)
	otelShutdown, err := setupTelemetry(context.Background(), serviceName)
	if err != nil {
		return err
	}
	defer func() {
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := otelShutdown(shutdownCtx); err != nil {
			logger.Error("telemetry shutdown failed", "error", err)
		}
	}()

	pool, err := openAnalyticsPool(context.Background(), logger, cfg.analyticsURL, cfg.migrationsPath)
	if err != nil {
		return err
	}
	defer pool.Close() // runs last: after the consumer loop has stopped touching it

	consumer := inboundkafka.NewAnalyticsConsumer(cfg.brokers, outboundkafka.AnalyticsTopic, cfg.group,
		analyticsstore.NewProjection(pool), logger)
	defer func() {
		if err := consumer.Close(); err != nil {
			logger.Error("closing the analytics consumer failed", "error", err)
		}
	}()

	var notReady atomic.Bool
	admin := &http.Server{Addr: cfg.adminAddr, Handler: newAdminMux(&notReady, logger, serviceName), ReadHeaderTimeout: 5 * time.Second}
	adminErr := make(chan error, 1)
	go func() {
		logger.Info("projector admin server listening", "addr", cfg.adminAddr)
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			adminErr <- err
		}
	}()

	consumerCtx, cancelConsumer := context.WithCancel(context.Background())
	defer cancelConsumer()
	consumerDone := make(chan error, 1)
	go func() {
		logger.Info("analytics consumer running", "topic", outboundkafka.AnalyticsTopic, "group_id", cfg.group, "brokers", cfg.brokers)
		consumerDone <- consumer.Run(consumerCtx)
	}()

	sig, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	select {
	case err := <-consumerDone:
		// The consumer only returns on cancellation or an unrecoverable
		// reader/commit failure: exit non-zero so the pod restarts.
		return fmt.Errorf("analytics consumer stopped unexpectedly: %w", err)
	case err := <-adminErr:
		return fmt.Errorf("admin server failed: %w", err)
	case <-sig.Done():
	}

	// Graceful shutdown: flip readiness first, drain the admin server, then
	// let the consumer finish the message in flight (commit or dead-letter)
	// before the pool closes.
	notReady.Store(true)
	ctx, cancel := context.WithTimeout(context.Background(), shutdownTimeout)
	defer cancel()
	shutdownErr := admin.Shutdown(ctx)
	cancelConsumer()
	return drainConsumer(consumerDone, ctx, shutdownErr, logger)
}

// drainConsumer waits for the analytics consumer to finish after its context
// was cancelled. The loop's FetchMessage returns the context cancellation on a
// graceful stop, so that is the expected outcome and stays unreported; any
// OTHER error (a reader failure that raced the shutdown) is joined onto the
// admin shutdown error so the process still exits non-zero. If the consumer
// misses the shutdown deadline the admin error is returned unchanged.
func drainConsumer(consumerDone <-chan error, deadline context.Context, shutdownErr error, logger *slog.Logger) error {
	select {
	case consumerErr := <-consumerDone:
		if consumerErr != nil && !errors.Is(consumerErr, context.Canceled) {
			logger.Warn("analytics consumer failed during shutdown", "error", consumerErr)
			return errors.Join(shutdownErr, consumerErr)
		}
	case <-deadline.Done():
		logger.Warn("analytics consumer did not stop before the shutdown deadline")
	}
	return shutdownErr
}

// newAdminMux serves /healthz (liveness, never flipped) and /readyz (flips to
// 503 as the first step of shutdown), carrying the fleet's Tier-1 HTTP RED
// middleware stack (ADR-0013): request ID, otelchi tracing, otelchi's RED
// duration metric, the request logger, then panic recovery. otelchi.Middleware
// and otelchimetric.NewServerRequestDuration resolve the global MeterProvider
// at construction, so the caller must install it (telemetry.Setup) first.
func newAdminMux(notReady *atomic.Bool, logger *slog.Logger, serviceName string) http.Handler {
	r := chi.NewRouter()
	metricCfg := otelchimetric.NewBaseConfig(serviceName)

	r.Use(middleware.RequestID)
	// Probe endpoints (/healthz) fire every few seconds per pod; excluding them
	// from otelchi spans and the otelchimetric RED histogram keeps dashboards and
	// traces free of health-check noise.
	r.Use(otelchi.Middleware(serviceName, otelchi.WithChiRoutes(r),
		otelchi.WithFilter(func(r *http.Request) bool { return r.URL.Path != "/healthz" })))
	requestDuration := otelchimetric.NewServerRequestDuration(metricCfg)
	r.Use(func(next http.Handler) http.Handler {
		instrumented := requestDuration(next)
		return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if req.URL.Path == "/healthz" {
				next.ServeHTTP(w, req)
				return
			}
			instrumented.ServeHTTP(w, req)
		})
	})
	r.Use(inboundhttp.RequestLogger(logger))
	r.Use(middleware.Recoverer)

	r.Get("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	r.Get("/readyz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if notReady.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"status":"not_ready"}`))
			return
		}
		_, _ = w.Write([]byte(`{"status":"ready"}`))
	})
	return r
}

// openAnalyticsPool applies the analytical migrations over the direct DSN,
// opens the writer pool and pings it, each under boot retry.
func openAnalyticsPool(ctx context.Context, logger *slog.Logger, url, migrationsPath string) (*pgxpool.Pool, error) {
	if err := bootretry.Retry(ctx, logger, "run analytics migrations", func() error {
		return postgres.RunMigrations(url, migrationsPath)
	}); err != nil {
		return nil, err
	}
	pool, err := analyticsstore.NewPool(ctx, url)
	if err != nil {
		return nil, err
	}
	if err := bootretry.Retry(ctx, logger, "ping analytics database", func() error { return pool.Ping(ctx) }); err != nil {
		pool.Close()
		return nil, err
	}
	return pool, nil
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// setupTelemetry installs the global TracerProvider/MeterProvider and
// starts Go runtime metrics (ADR 0012). It MUST run before newAdminMux --
// otelchi and otelchimetric resolve the global MeterProvider at
// construction. Export never blocks: a missing Collector means dropped
// telemetry, not a service that will not start.
func setupTelemetry(ctx context.Context, serviceName string) (func(context.Context) error, error) {
	shutdown, err := telemetry.Setup(ctx, serviceName, getenv("SERVICE_VERSION", "dev"),
		getenv("OTEL_EXPORTER_OTLP_ENDPOINT", telemetry.DefaultOTLPEndpoint))
	if err != nil {
		return nil, fmt.Errorf("telemetry setup: %w", err)
	}
	return shutdown, nil
}

func newLogger(level string) *slog.Logger {
	var lvl slog.Level
	switch strings.ToLower(level) {
	case "debug":
		lvl = slog.LevelDebug
	case "warn", "warning":
		lvl = slog.LevelWarn
	case "error":
		lvl = slog.LevelError
	default:
		lvl = slog.LevelInfo
	}
	return slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: lvl}))
}
