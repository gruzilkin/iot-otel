package metrics

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel/attribute"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// copyingMiddleware mimics scs.LoadAndSave: it hands the next handler a copy of
// the request, so the pattern ServeMux sets never reaches the outer handler.
func copyingMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		next.ServeHTTP(w, r.WithContext(r.Context()))
	})
}

func TestHTTPHandlerNamesSpansByRoute(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tp := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(rec))

	mux := http.NewServeMux()
	ok := func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) }
	mux.HandleFunc("GET /charts/{deviceId}", ok)
	mux.HandleFunc("GET /charts/{deviceId}/realtime", ok)
	mux.HandleFunc("GET /healthz", ok)
	mux.Handle("GET /css/", http.HandlerFunc(ok))
	h := NewHTTPHandler(copyingMiddleware(otelhttp.RouteMiddleware(mux)), otelhttp.WithTracerProvider(tp))

	for _, path := range []string{"/charts/42", "/charts/42/realtime", "/healthz", "/css/site.css"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, nil))
	}

	spans := rec.Ended()
	if len(spans) != 1 {
		names := make([]string, len(spans))
		for i, s := range spans {
			names[i] = s.Name()
		}
		t.Fatalf("got %d spans %v, want only the chart page (realtime, healthz and static filtered)", len(spans), names)
	}
	if got, want := spans[0].Name(), "GET /charts/{deviceId}"; got != want {
		t.Errorf("span name = %q, want %q", got, want)
	}
	var route string
	for _, a := range spans[0].Attributes() {
		if a.Key == attribute.Key("http.route") {
			route = a.Value.AsString()
		}
	}
	if route != "/charts/{deviceId}" {
		t.Errorf("http.route = %q, want /charts/{deviceId}", route)
	}
}
