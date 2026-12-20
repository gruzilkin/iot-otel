// Package storage owns persistence of sensor readings to PostgreSQL.
package storage

import (
	"context"

	"github.com/exaring/otelpgx"
	"github.com/gruzilkin/iot-otel/server/internal/model"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.opentelemetry.io/otel/metric/noop"
)

// Writer accepts readings for durable storage. Implementations may batch.
type Writer interface {
	// Enqueue hands a reading off for writing. It may block to apply
	// backpressure, and returns ErrClosed once the writer is shutting down.
	Enqueue(r model.Reading) error
	// Close flushes buffered readings and stops the writer.
	Close(ctx context.Context) error
}

// DB is the subset of pgxpool.Pool the writer needs, kept small for testing.
type DB interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// NewPool opens a pgx connection pool instrumented with OpenTelemetry, using the
// global tracer provider (a no-op until main installs a real one). Inside a
// traced operation, pgx adds child spans for the pool acquire and the SQL itself
// under the caller's StartQuery span. otelpgx's own duration metric is off:
// StartQuery records db.client.operation.duration with explicit names instead.
func NewPool(ctx context.Context, dsn string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	cfg.ConnConfig.Tracer = otelpgx.NewTracer(otelpgx.WithMeterProvider(noop.NewMeterProvider()))
	return pgxpool.NewWithConfig(ctx, cfg)
}
