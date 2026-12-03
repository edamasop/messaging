package messaging

import (
	"context"
	"fmt"

	"go.opentelemetry.io/otel/attribute"
)

// Attribute is a transport-neutral span attribute. Handlers and extractors use
// it so business code does not need to import the OpenTelemetry API.
type Attribute struct {
	Key   string
	Value any
}

// HandlerResult is what an EventHandler returns. Retry controls whether the
// consumer retries the message; Attributes are applied to the consumer span by
// the messaging layer, whether the handler succeeded or failed.
type HandlerResult struct {
	Retry      bool
	Err        error
	Attributes []Attribute
}

// EventHandler processes one event envelope. The context carries the trace
// context extracted from the Kafka message; the Event carries the event id and
// correlation metadata used by inbox deduplication and causality.
type EventHandler func(context.Context, Event) HandlerResult

// WithEventAttributes decorates a handler with attributes extracted from the
// incoming payload. Extractors run after the handler so that result attributes
// are kept as well; extraction happens even when the handler fails, which
// makes failed events searchable by business id.
func WithEventAttributes(
	extract func(Event) []Attribute,
	next EventHandler,
) EventHandler {
	return func(ctx context.Context, event Event) HandlerResult {
		result := next(ctx, event)
		if extract != nil {
			result.Attributes = append(extract(event), result.Attributes...)
		}

		return result
	}
}

// toOTelAttributes converts the neutral representation used by handlers into
// OpenTelemetry attributes. Unknown types are rendered with fmt.Sprint instead
// of being dropped.
func toOTelAttributes(attrs []Attribute) []attribute.KeyValue {
	converted := make([]attribute.KeyValue, 0, len(attrs))
	for _, attr := range attrs {
		switch value := attr.Value.(type) {
		case string:
			converted = append(converted, attribute.String(attr.Key, value))
		case int:
			converted = append(converted, attribute.Int(attr.Key, value))
		case int32:
			converted = append(converted, attribute.Int64(attr.Key, int64(value)))
		case int64:
			converted = append(converted, attribute.Int64(attr.Key, value))
		case uint:
			converted = append(converted, attribute.Int64(attr.Key, int64(value)))
		case uint64:
			converted = append(converted, attribute.Int64(attr.Key, int64(value)))
		case float32:
			converted = append(converted, attribute.Float64(attr.Key, float64(value)))
		case float64:
			converted = append(converted, attribute.Float64(attr.Key, value))
		case bool:
			converted = append(converted, attribute.Bool(attr.Key, value))
		default:
			converted = append(converted, attribute.String(attr.Key, fmt.Sprint(value)))
		}
	}

	return converted
}
