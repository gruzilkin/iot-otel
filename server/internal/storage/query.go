package storage

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	semconv "go.opentelemetry.io/otel/semconv/v1.40.0"
	"go.opentelemetry.io/otel/trace"
)

const scope = "github.com/gruzilkin/iot-otel/server/internal/storage"

// Instruments resolve through the global providers, so they are no-ops until
// main installs real ones (and pick those up once it does).
var (
	tracer        = otel.Tracer(scope)
	queryDuration metric.Float64Histogram
)

func init() {
	var err error
	queryDuration, err = otel.Meter(scope).Float64Histogram("db.client.operation.duration",
		metric.WithUnit("s"),
		metric.WithDescription("Duration of a named database operation, as seen by its caller: pool acquire, query and reading the rows."),
		metric.WithExplicitBucketBoundaries(0.001, 0.005, 0.01, 0.05, 0.1, 0.5, 1, 5, 10),
	)
	if err != nil {
		panic(fmt.Sprintf("storage: create query duration histogram: %v", err))
	}
}

// Query is one named database operation in flight. End it exactly once.
type Query struct {
	span  trace.Span // our own span, or a no-op one when the caller isn't traced
	attrs []attribute.KeyValue
	start time.Time
}

// StartQuery begins a named database operation. name becomes the span name and
// the db.operation.name attribute; attrs go on both the span and the duration
// metric, so keep them low-cardinality (a sensor name, not a timestamp). Add
// span-only detail with Span().SetAttributes.
//
// The operation gets its own span only inside an already-traced operation (an
// HTTP request); background callers such as the batch writer would otherwise
// start a fresh trace on every flush. The metric is recorded either way.
func StartQuery(ctx context.Context, name string, attrs ...attribute.KeyValue) (context.Context, *Query) {
	all := make([]attribute.KeyValue, 0, len(attrs)+2)
	all = append(all, semconv.DBSystemNamePostgreSQL, semconv.DBOperationName(name))
	all = append(all, attrs...)

	q := &Query{attrs: all, start: time.Now(), span: noopSpan}
	if trace.SpanFromContext(ctx).IsRecording() {
		ctx, q.span = tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindClient), trace.WithAttributes(all...))
	}
	return ctx, q
}

var noopSpan = trace.SpanFromContext(context.Background())

// Span returns the operation's span, for span-only attributes such as row counts.
func (q *Query) Span() trace.Span { return q.span }

// End records the duration and ends the span. err is the operation's outcome;
// pgx.ErrNoRows counts as success, since "no such row" is an answer, not a failure.
func (q *Query) End(err error) {
	attrs := q.attrs
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		attrs = append(attrs[:len(attrs):len(attrs)], semconv.ErrorTypeKey.String(errorType(err)))
		q.span.RecordError(err)
		q.span.SetStatus(codes.Error, err.Error())
	}
	queryDuration.Record(context.Background(), time.Since(q.start).Seconds(), metric.WithAttributes(attrs...))
	q.span.End()
}

// errorType classifies a failure for the error.type attribute without letting
// error messages into metric labels: the Postgres SQLSTATE when the server
// rejected the query, otherwise a fixed category.
func errorType(err error) string {
	var pgErr *pgconn.PgError
	switch {
	case errors.As(err, &pgErr):
		return pgErr.Code
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return semconv.ErrorTypeOther.Value.AsString()
	}
}
