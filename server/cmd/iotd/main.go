// Command iotd is the single IoT backend binary: it serves the gRPC ingestion
// API (devices) and the HTTP API (browsers, incl. an SSE realtime stream), bridged by an in-memory
// hub. The web UI, auth, and metrics arrive in later phases.
package main

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/exaring/otelpgx"
	ingestv1 "github.com/gruzilkin/iot-otel/server/api/gen/ingest/v1"
	"github.com/gruzilkin/iot-otel/server/internal/auth"
	"github.com/gruzilkin/iot-otel/server/internal/charts"
	"github.com/gruzilkin/iot-otel/server/internal/config"
	"github.com/gruzilkin/iot-otel/server/internal/devices"
	"github.com/gruzilkin/iot-otel/server/internal/hub"
	"github.com/gruzilkin/iot-otel/server/internal/ingest"
	"github.com/gruzilkin/iot-otel/server/internal/logging"
	"github.com/gruzilkin/iot-otel/server/internal/metrics"
	"github.com/gruzilkin/iot-otel/server/internal/realtime"
	"github.com/gruzilkin/iot-otel/server/internal/sensors"
	"github.com/gruzilkin/iot-otel/server/internal/storage"
	"github.com/gruzilkin/iot-otel/server/internal/web"
	"go.opentelemetry.io/contrib/bridges/otelslog"
	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"google.golang.org/grpc"
)

// authorizer adapts the auth session + device ownership into the single-method
// Authorizer the charts/realtime handlers expect.
type authorizer struct {
	auth    *auth.Auth
	devices *devices.Service
}

func (a authorizer) Authorize(ctx context.Context, deviceID int64) (bool, error) {
	uid, ok := a.auth.UserID(ctx)
	if !ok {
		return false, nil
	}
	return a.devices.CanAccess(ctx, uid, deviceID)
}

const (
	gracefulStopWait = 5 * time.Second
	shutdownWait     = 10 * time.Second
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stdout, nil))
	if err := run(log); err != nil {
		log.Error("fatal", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	cfg := config.Load()

	// Wire OTel log export before anything else logs: the batch writer and every
	// handler below capture this logger, so the OTLP handler must be attached
	// first. Logs fan out to stdout AND OTLP when enabled; stdout only otherwise.
	if metrics.LogsEnabled() {
		lp, err := metrics.NewLoggerProvider(context.Background())
		if err != nil {
			return err
		}
		// Registered before pool.Close below, so by LIFO it flushes last.
		defer func() { _ = lp.Shutdown(context.Background()) }()
		otelH := otelslog.NewHandler("github.com/gruzilkin/iot-otel/server", otelslog.WithLoggerProvider(lp))
		log = slog.New(logging.Fanout(log.Handler(), otelH))
		slog.SetDefault(log)
		log.Info("OTel logs enabled")
	} else {
		slog.SetDefault(log)
		log.Info("OTel logs disabled (set OTEL_EXPORTER_OTLP_ENDPOINT to enable)")
	}

	// Install the global tracer and meter providers before building anything
	// instrumented (the pgx pool, the HTTP handler), and register them before
	// pool.Close so that, by LIFO, they flush after the pool is gone.
	if metrics.TracesEnabled() {
		tp, err := metrics.NewTracerProvider(context.Background())
		if err != nil {
			return err
		}
		defer func() { _ = tp.Shutdown(context.Background()) }()
		otel.SetTracerProvider(tp)
		log.Info("OTel traces enabled")
	} else {
		log.Info("OTel traces disabled (set OTEL_EXPORTER_OTLP_ENDPOINT to enable)")
	}
	var mp *sdkmetric.MeterProvider
	if metrics.Enabled() {
		var err error
		if mp, err = metrics.NewMeterProvider(context.Background()); err != nil {
			return err
		}
		defer func() { _ = mp.Shutdown(context.Background()) }()
		otel.SetMeterProvider(mp)
	}

	pool, err := storage.NewPool(context.Background(), cfg.DatabaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	h := hub.New()
	writer := storage.NewBatchWriter(pool, cfg.BatchMaxSize, cfg.BatchQueueCap, cfg.BatchMaxLatency, log)
	tokens := auth.NewTokenStore(pool)

	if mp != nil {
		meter := mp.Meter("github.com/gruzilkin/iot-otel/server")
		agg, err := metrics.NewAggregator(meter)
		if err != nil {
			return err
		}
		go agg.Run(h.SubscribeAll())
		if err := metrics.RegisterRuntime(meter, h, writer); err != nil {
			return err
		}
		// Connection pool gauges (in use, idle, acquire waits): shows whether
		// queries queue for a connection.
		if err := otelpgx.RecordStats(pool); err != nil {
			return err
		}
		log.Info("OTel metrics enabled")
	} else {
		log.Info("OTel metrics disabled (set OTEL_EXPORTER_OTLP_ENDPOINT to enable)")
	}

	// gRPC is served in plaintext; a fronting proxy (e.g. nginx) terminates TLS
	// and forwards to this service on a trusted network.
	grpcServer := grpc.NewServer(grpc.ChainStreamInterceptor(auth.StreamAuthInterceptor(tokens)))
	ingestv1.RegisterIngestServiceServer(grpcServer, ingest.NewService(writer, h, log))

	sessions := auth.NewSessionManager()
	// GitHub OAuth is the only login path, so it is required: without it the web
	// tier has no way to authenticate. Fail fast rather than booting a server
	// that silently 501s every login attempt.
	if cfg.OAuthClientID == "" || cfg.OAuthClientSecret == "" {
		return fmt.Errorf("OAUTH_GITHUB_CLIENT_ID and OAUTH_GITHUB_CLIENT_SECRET are required")
	}
	provider := auth.NewGitHubProvider(cfg.OAuthClientID, cfg.OAuthClientSecret, cfg.OAuthRedirectURL)
	authH := auth.New(sessions, provider, log)

	deviceSvc := devices.NewService(devices.NewRepo(pool))
	authz := authorizer{auth: authH, devices: deviceSvc}

	// Cancelled at shutdown to release open SSE streams; without it they hold
	// httpServer.Shutdown open until its deadline.
	streamCtx, cancelStreams := context.WithCancel(context.Background())
	defer cancelStreams()

	chartsHandler := charts.NewHandler(sensors.NewService(sensors.NewPgxRepo(pool)), authz, log)
	realtimeHandler := realtime.NewHandler(h, authz, streamCtx, log)
	devicesHandler := devices.NewHandler(deviceSvc, authH, authH.CSRFToken, log)

	mux := http.NewServeMux()

	// Auth endpoints (no session required).
	mux.HandleFunc("GET /login", authH.Login)
	mux.HandleFunc("GET /oauth2/callback", authH.Callback)

	// Static assets (public).
	mux.Handle("GET /css/", web.StaticHandler())

	// Health/readiness (public).
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok"))
	})
	mux.HandleFunc("GET /readyz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := pool.Ping(ctx); err != nil {
			http.Error(w, "db unavailable", http.StatusServiceUnavailable)
			return
		}
		_, _ = w.Write([]byte("ready"))
	})

	// Charts: page redirects to login when unauthenticated; partial + realtime
	// return 401 (matching the legacy entry-point behaviour).
	mux.Handle("GET /charts/{deviceId}/realtime", authH.RequireUserAPI(realtimeHandler))
	mux.Handle("GET /charts/{deviceId}/partial", authH.RequireUserAPI(http.HandlerFunc(chartsHandler.Partial)))
	mux.Handle("GET /charts/{deviceId}", authH.RequireUser(http.HandlerFunc(chartsHandler.Page)))

	// Device management (HTML/HTMX; redirect on missing session).
	mux.Handle("GET /devices", authH.RequireUser(http.HandlerFunc(devicesHandler.Index)))
	mux.Handle("POST /devices", authH.RequireUser(http.HandlerFunc(devicesHandler.Create)))
	mux.Handle("GET /devices/{id}", authH.RequireUser(http.HandlerFunc(devicesHandler.Detail)))
	mux.Handle("DELETE /devices/{id}", authH.RequireUser(http.HandlerFunc(devicesHandler.Delete)))
	mux.Handle("POST /devices/{id}/tokens", authH.RequireUser(http.HandlerFunc(devicesHandler.AddToken)))
	mux.Handle("DELETE /devices/{deviceId}/tokens/{tokenId}", authH.RequireUser(http.HandlerFunc(devicesHandler.DeleteToken)))

	mux.HandleFunc("GET /{$}", func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, "/devices", http.StatusFound)
	})

	// Sessions load/save wraps everything; CSRF guards mutating requests. The
	// OTel handler is outermost so its span covers the whole request, and
	// RouteMiddleware sits directly on the mux to report the matched route back
	// to it through the request copies the middleware in between makes.
	rootHandler := metrics.NewHTTPHandler(sessions.LoadAndSave(authH.RequireCSRF(otelhttp.RouteMiddleware(mux))))
	httpServer := &http.Server{Addr: cfg.HTTPAddr, Handler: rootHandler}

	grpcLis, err := net.Listen("tcp", cfg.GRPCAddr)
	if err != nil {
		return err
	}

	errCh := make(chan error, 2)
	go func() {
		log.Info("gRPC ingest listening", "addr", cfg.GRPCAddr)
		errCh <- grpcServer.Serve(grpcLis)
	}()
	go func() {
		log.Info("HTTP listening", "addr", cfg.HTTPAddr)
		if err := httpServer.ListenAndServe(); !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, os.Interrupt, syscall.SIGTERM)

	select {
	case err := <-errCh:
		return err
	case <-stop:
		log.Info("shutting down")
	}

	// Release long-lived SSE streams first, otherwise they keep httpServer.Shutdown
	// blocked until its deadline while browsers stay connected.
	cancelStreams()

	// Close the HTTP and gRPC front doors concurrently so their grace windows
	// overlap instead of summing (which could exceed Docker's stop grace and get
	// us SIGKILLed before the final DB flush).
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		ctx, cancel := context.WithTimeout(context.Background(), shutdownWait)
		defer cancel()
		_ = httpServer.Shutdown(ctx)
	}()
	go func() {
		defer wg.Done()
		stopped := make(chan struct{})
		go func() {
			grpcServer.GracefulStop()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-time.After(gracefulStopWait):
			log.Warn("graceful stop timed out; forcing")
			grpcServer.Stop()
		}
	}()
	wg.Wait()

	// Ingest is stopped, so the queue is now final. Flush it last on its own budget
	// rather than a shutdown deadline that the HTTP/gRPC teardown may have spent —
	// the deferred pool.Close must not tear the pool down under an in-flight flush.
	flushCtx, cancel := context.WithTimeout(context.Background(), shutdownWait)
	defer cancel()
	return writer.Close(flushCtx)
}
