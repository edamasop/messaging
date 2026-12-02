// Package tracing wires OpenTelemetry into the services.
//
// It is deliberately small: one initializer for the OTLP/gRPC exporter that
// ships spans to Tempo, an HTTP server/client helper, and the propagator setup
// that lets the Kafka producer and consumer join one trace across services.
package tracing

import (
	"context"
	"strings"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
)

// Config controls the tracer provider.
type Config struct {
	// ServiceName is reported as service.name in Tempo.
	ServiceName string
	// Endpoint is the Tempo/OTLP gRPC address, for example 172.24.241.67:4317.
	// An empty endpoint disables export (spans are still created, but dropped).
	Endpoint string
	// Environment is reported as deployment.environment.name.
	Environment string
	// SampleRatio is the fraction of root traces to keep. <= 0 means 1.0.
	SampleRatio float64
}

// Shutdown flushes buffered spans. Safe to call when tracing is disabled.
type Shutdown func(context.Context) error

// Init installs the global propagator and, when an endpoint is configured, a
// batching OTLP tracer provider. Tracing failures must never keep a service
// from starting, so callers are expected to log the error and continue.
func Init(ctx context.Context, cfg Config) (Shutdown, error) {
	// The propagator is installed even without an exporter: it is what makes
	// traceparent headers flow through Kafka and HTTP.
	otel.SetTextMapPropagator(propagation.NewCompositeTextMapPropagator(
		propagation.TraceContext{},
		propagation.Baggage{},
	))

	endpoint := strings.TrimSpace(cfg.Endpoint)
	if endpoint == "" {
		return func(context.Context) error { return nil }, nil
	}

	// The OTLP environment variable is a URL, while users often write just
	// host:port. Normalize once so the SDK does not log a parse warning.
	if !strings.Contains(endpoint, "://") {
		endpoint = "http://" + endpoint
	}

	exporter, err := otlptracegrpc.New(ctx,
		otlptracegrpc.WithEndpointURL(endpoint),
		otlptracegrpc.WithTimeout(5*time.Second),
	)
	if err != nil {
		return nil, err
	}

	ratio := cfg.SampleRatio
	if ratio <= 0 {
		ratio = 1
	}

	attrs := []attribute.KeyValue{
		attribute.String("service.name", cfg.ServiceName),
	}
	if cfg.Environment != "" {
		attrs = append(attrs, attribute.String("deployment.environment.name", cfg.Environment))
	}

	res, err := resource.Merge(
		resource.Default(),
		resource.NewSchemaless(attrs...),
	)
	if err != nil {
		// A schema conflict is not fatal: fall back to the attributes only.
		res = resource.NewSchemaless(attrs...)
	}

	provider := sdktrace.NewTracerProvider(
		sdktrace.WithBatcher(exporter),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))),
	)
	otel.SetTracerProvider(provider)

	return provider.Shutdown, nil
}
