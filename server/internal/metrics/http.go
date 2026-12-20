package metrics

import (
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
)

// NewHTTPHandler wraps the whole HTTP stack in a server span and the
// http.server.request.duration histogram. Route tracking names spans and tags
// the metric by route pattern (GET /charts/{deviceId}) instead of raw path: the
// router must be wrapped in otelhttp.RouteMiddleware, because the session and
// CSRF middleware in between copy the request, so this outer handler never sees
// the pattern ServeMux sets.
//
// Health probes and static assets are filtered out as noise, and so is the
// realtime SSE stream: it stays open for as long as the tab does, so its span
// would last hours and its duration would swamp the latency histogram.
func NewHTTPHandler(h http.Handler, opts ...otelhttp.Option) http.Handler {
	opts = append([]otelhttp.Option{
		otelhttp.WithRouteTracking(),
		otelhttp.WithFilter(traced),
	}, opts...)
	return otelhttp.NewHandler(h, "http", opts...)
}

func traced(r *http.Request) bool {
	switch {
	case r.URL.Path == "/healthz", r.URL.Path == "/readyz":
		return false
	case strings.HasPrefix(r.URL.Path, "/css/"):
		return false
	case strings.HasSuffix(r.URL.Path, "/realtime"):
		return false
	}
	return true
}
