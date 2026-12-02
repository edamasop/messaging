package tracing

import (
	"context"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"
)

// TraceID returns the hex trace id of the active span, or "" when the context
// carries no valid span. It lets the HTTP access log point at a Tempo trace
// without importing the OpenTelemetry API into every service.
func TraceID(ctx context.Context) string {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return ""
	}

	return spanContext.TraceID().String()
}

// SpanID returns the hex span id of the active span, or "".
func SpanID(ctx context.Context) string {
	spanContext := trace.SpanContextFromContext(ctx)
	if !spanContext.IsValid() {
		return ""
	}

	return spanContext.SpanID().String()
}

// SetSpanAttributes attaches attributes to the active span (a no-op when the
// context has none).
func SetSpanAttributes(ctx context.Context, attrs ...attribute.KeyValue) {
	trace.SpanFromContext(ctx).SetAttributes(attrs...)
}

// SetOrderID annotates the active span with the business order id.
func SetOrderID(ctx context.Context, id int64) {
	SetSpanAttributes(ctx, attribute.Int64("order.id", id))
}

// SetPaymentID annotates the active span with the business payment id.
func SetPaymentID(ctx context.Context, id int64) {
	SetSpanAttributes(ctx, attribute.Int64("payment.id", id))
}

// SetShipmentID annotates the active span with the business shipment id.
func SetShipmentID(ctx context.Context, id int64) {
	SetSpanAttributes(ctx, attribute.Int64("shipment.id", id))
}

// SetOrderStatus annotates the active span with the resulting order status.
func SetOrderStatus(ctx context.Context, status string) {
	SetSpanAttributes(ctx, attribute.String("order.status", status))
}

// SetPaymentStatus annotates the active span with the resulting payment status.
func SetPaymentStatus(ctx context.Context, status string) {
	SetSpanAttributes(ctx, attribute.String("payment.status", status))
}

// SetShipmentStatus annotates the active span with the shipment status.
func SetShipmentStatus(ctx context.Context, status string) {
	SetSpanAttributes(ctx, attribute.String("shipment.status", status))
}
