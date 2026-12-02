package tracing

import (
	"net/http"
	"strings"

	"go.opentelemetry.io/contrib/instrumentation/net/http/otelhttp"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

// HTTPMiddleware starts a server span for every request, extracts an incoming
// traceparent header, and names the span after the matched mux pattern once
// routing has happened (the raw path would explode span cardinality).
func HTTPMiddleware(serviceName string, next http.Handler) http.Handler {
	tracer := otel.Tracer(serviceName)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Probe and scrape endpoints fire every few seconds; tracing them would
		// drown real requests in Tempo without adding any diagnostic value.
		if isProbePath(r.URL.Path) {
			next.ServeHTTP(w, r)
			return
		}

		ctx := otel.GetTextMapPropagator().Extract(
			r.Context(),
			propagation.HeaderCarrier(r.Header),
		)

		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}

		ctx, span := tracer.Start(ctx, r.Method+" "+r.URL.Path,
			trace.WithSpanKind(trace.SpanKindServer),
			trace.WithAttributes(
				// Current semantic conventions.
				attribute.String("http.request.method", r.Method),
				attribute.String("url.path", r.URL.Path),
				attribute.String("url.scheme", scheme),
				attribute.String("server.address", r.Host),
				attribute.String("client.address", r.RemoteAddr),
				attribute.String("user_agent.original", r.UserAgent()),
				// Legacy conventions are kept for Grafana/Tempo versions that
				// still key their HTTP view off http.method/http.status_code.
				attribute.String("http.method", r.Method),
				attribute.String("http.target", r.URL.RequestURI()),
				attribute.String("http.url", scheme+"://"+r.Host+r.URL.RequestURI()),
			),
		)
		defer span.End()

		recorder := &statusRecorder{ResponseWriter: w}
		request := r.WithContext(ctx)
		next.ServeHTTP(recorder, request)

		route := request.Pattern
		if route == "" {
			route = "unmatched"
		}
		// ServeMux patterns include the method (for example "POST /v1/orders");
		// only add the method when the pattern does not carry one.
		if strings.HasPrefix(route, r.Method+" ") {
			span.SetName(route)
		} else {
			span.SetName(r.Method + " " + route)
		}

		status := recorder.status
		if status == 0 {
			status = http.StatusOK
		}

		span.SetAttributes(
			attribute.String("http.route", route),
			attribute.Int("http.response.status_code", status),
			attribute.Int("http.status_code", status), // legacy alias
			attribute.Int64("http.response.body.size", recorder.bytes),
		)

		if status >= http.StatusInternalServerError {
			span.SetStatus(codes.Error, http.StatusText(status))
		}
	})
}

// HTTPTransport instruments outgoing HTTP calls (for example the payment
// gateway request) with client spans. A nil base uses http.DefaultTransport.
func HTTPTransport(base http.RoundTripper) http.RoundTripper {
	if base == nil {
		base = http.DefaultTransport
	}

	return otelhttp.NewTransport(base)
}

func isProbePath(path string) bool {
	return strings.HasPrefix(path, "/health") ||
		strings.HasPrefix(path, "/ready") ||
		strings.HasPrefix(path, "/metrics")
}

type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int64
}

func (r *statusRecorder) WriteHeader(status int) {
	if r.status != 0 {
		return
	}

	r.status = status
	r.ResponseWriter.WriteHeader(status)
}

func (r *statusRecorder) Write(body []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}

	n, err := r.ResponseWriter.Write(body)
	r.bytes += int64(n)

	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer (Flush,
// Hijack, deadlines) through the recorder.
func (r *statusRecorder) Unwrap() http.ResponseWriter {
	return r.ResponseWriter
}
