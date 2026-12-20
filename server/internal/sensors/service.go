package sensors

import (
	"context"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"golang.org/x/sync/errgroup"
)

// tracer resolves through the global provider, so it stays a no-op until main
// installs a real one.
var tracer = otel.Tracer("github.com/gruzilkin/iot-otel/server/internal/sensors")

// endSpan records err (if any) on span and ends it.
func endSpan(span trace.Span, err error) {
	if err != nil {
		span.RecordError(err)
		span.SetStatus(codes.Error, err.Error())
	}
	span.End()
}

// SensorRepo fetches a single downsampled series.
type SensorRepo interface {
	SmartFind(ctx context.Context, deviceID int64, sensorName string, start, end time.Time, limit int) ([]Point, error)
}

type Service struct {
	repo SensorRepo
}

func NewService(repo SensorRepo) *Service { return &Service{repo: repo} }

// ReadData fetches the series for each sensor concurrently (one query per
// sensor), mirroring the legacy coroutine fan-out.
func (s *Service) ReadData(ctx context.Context, deviceID int64, names []string, start, end time.Time, limit int) (_ map[string][]Point, err error) {
	ctx, span := tracer.Start(ctx, "sensors.ReadData", trace.WithAttributes(
		attribute.Int64("iot.device.id", deviceID),
		attribute.Int("iot.sensor.count", len(names)),
		attribute.String("iot.range.start", start.UTC().Format(time.RFC3339)),
		attribute.String("iot.range.end", end.UTC().Format(time.RFC3339)),
		attribute.Float64("iot.range.hours", end.Sub(start).Hours()),
		attribute.Int("iot.limit", limit),
	))
	defer func() { endSpan(span, err) }()

	results := make([][]Point, len(names))
	g, ctx := errgroup.WithContext(ctx)
	for i, name := range names {
		g.Go(func() error {
			pts, err := s.repo.SmartFind(ctx, deviceID, name, start, end, limit)
			if err != nil {
				return err
			}
			results[i] = pts
			return nil
		})
	}
	if err = g.Wait(); err != nil {
		return nil, err
	}
	out := make(map[string][]Point, len(names))
	for i, name := range names {
		out[name] = results[i]
	}
	return out, nil
}
