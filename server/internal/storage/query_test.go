package storage

import (
	"context"
	"errors"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestStartQuery installs global providers, which the package-level instruments
// delegate to; the global delegation binds once per process, so every case lives
// in this one test.
func TestStartQuery(t *testing.T) {
	spans := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(spans))
	reader := sdkmetric.NewManualReader()
	otel.SetTracerProvider(tp)
	otel.SetMeterProvider(sdkmetric.NewMeterProvider(sdkmetric.WithReader(reader)))

	sensor := attribute.String("iot.sensor.name", "pressure")

	// Inside a traced request: a child span named after the operation.
	parentCtx, parent := tp.Tracer("test").Start(context.Background(), "GET /charts/{deviceId}")
	_, q := StartQuery(parentCtx, "SmartFind", sensor)
	q.Span().SetAttributes(attribute.Int("iot.points", 3))
	q.End(nil)

	// Background caller: metric only, no span.
	_, q = StartQuery(context.Background(), "InsertReadings")
	q.End(nil)

	// Failures: SQLSTATE for server errors; ErrNoRows is not a failure.
	_, q = StartQuery(parentCtx, "GetDevice")
	q.End(&pgconn.PgError{Code: "42P01", Message: "relation does not exist"})
	_, q = StartQuery(parentCtx, "ListTokens")
	q.End(pgx.ErrNoRows)
	_, q = StartQuery(context.Background(), "LookupDeviceToken")
	q.End(context.DeadlineExceeded)
	parent.End()

	byName := map[string]sdktrace.ReadOnlySpan{}
	for _, s := range spans.Ended() {
		byName[s.Name()] = s
	}
	if _, ok := byName["InsertReadings"]; ok {
		t.Error("background query started a span; want metric only")
	}
	if _, ok := byName["LookupDeviceToken"]; ok {
		t.Error("background query started a span; want metric only")
	}
	sf, ok := byName["SmartFind"]
	if !ok {
		t.Fatalf("no SmartFind span; got %v", keys(byName))
	}
	if sf.Parent().SpanID() != parent.SpanContext().SpanID() {
		t.Error("SmartFind span is not a child of the request span")
	}
	assertAttr(t, sf.Attributes(), "db.operation.name", "SmartFind")
	assertAttr(t, sf.Attributes(), "iot.sensor.name", "pressure")
	if gd := byName["GetDevice"]; gd == nil || gd.Status().Code != codes.Error {
		t.Error("failed GetDevice span should have error status")
	}
	if lt := byName["ListTokens"]; lt == nil || lt.Status().Code == codes.Error {
		t.Error("ErrNoRows should not mark ListTokens as failed")
	}

	var rm metricdata.ResourceMetrics
	if err := reader.Collect(context.Background(), &rm); err != nil {
		t.Fatal(err)
	}
	points := map[string]*attribute.Set{}
	for _, sm := range rm.ScopeMetrics {
		for _, m := range sm.Metrics {
			if m.Name != "db.client.operation.duration" {
				continue
			}
			for _, dp := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				op, _ := dp.Attributes.Value("db.operation.name")
				points[op.AsString()] = &dp.Attributes
			}
		}
	}
	for _, op := range []string{"SmartFind", "InsertReadings", "GetDevice", "ListTokens", "LookupDeviceToken"} {
		if _, ok := points[op]; !ok {
			t.Errorf("no duration recorded for %s", op)
		}
	}
	assertSetAttr(t, points["SmartFind"], "iot.sensor.name", "pressure")
	assertSetAttr(t, points["GetDevice"], "error.type", "42P01")
	assertSetAttr(t, points["LookupDeviceToken"], "error.type", "timeout")
	if p := points["ListTokens"]; p != nil && p.HasValue("error.type") {
		t.Error("ErrNoRows should not set error.type")
	}
	if p := points["SmartFind"]; p != nil && p.HasValue("iot.points") {
		t.Error("span-only attribute leaked into the metric")
	}
}

func TestErrorTypeWrapped(t *testing.T) {
	err := errors.Join(errors.New("flush"), &pgconn.PgError{Code: "23503"})
	if got := errorType(err); got != "23503" {
		t.Errorf("errorType = %q, want 23503", got)
	}
}

func keys(m map[string]sdktrace.ReadOnlySpan) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	return out
}

func assertAttr(t *testing.T, attrs []attribute.KeyValue, key, want string) {
	t.Helper()
	set := attribute.NewSet(attrs...)
	assertSetAttr(t, &set, key, want)
}

func assertSetAttr(t *testing.T, set *attribute.Set, key, want string) {
	t.Helper()
	if set == nil {
		t.Errorf("no attributes recorded; want %s = %q", key, want)
		return
	}
	v, ok := set.Value(attribute.Key(key))
	if !ok || v.AsString() != want {
		t.Errorf("%s = %q (present %v), want %q", key, v.AsString(), ok, want)
	}
}
