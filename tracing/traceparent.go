package tracing

import (
	"context"

	"go.opentelemetry.io/otel"
)

// traceParentCarrier is the minimal TextMapCarrier needed to persist and
// restore a W3C traceparent value in an outbox row.
type traceParentCarrier struct {
	traceParent string
	traceState  string
}

func (c *traceParentCarrier) Get(key string) string {
	switch key {
	case "traceparent":
		return c.traceParent
	case "tracestate":
		return c.traceState
	default:
		return ""
	}
}

func (c *traceParentCarrier) Set(key, value string) {
	switch key {
	case "traceparent":
		c.traceParent = value
	case "tracestate":
		c.traceState = value
	}
}

func (c *traceParentCarrier) Keys() []string {
	return []string{"traceparent", "tracestate"}
}

// TraceParent serializes the active span context as a W3C traceparent header.
// An empty string means the context has no valid span; the outbox row is then
// published as a new root trace, exactly as before this feature.
func TraceParent(ctx context.Context) string {
	carrier := &traceParentCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	return carrier.traceParent
}

// ContextWithTraceParent restores a trace context persisted in an outbox row.
// The restored context is a remote parent, so spans created by the poller and
// by Kafka consumers become children of the original request span.
func ContextWithTraceParent(ctx context.Context, traceParent string) context.Context {
	if traceParent == "" {
		return ctx
	}

	carrier := &traceParentCarrier{traceParent: traceParent}

	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
