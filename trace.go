package messaging

import (
	"context"
	"strings"

	"github.com/segmentio/kafka-go"
	"go.opentelemetry.io/otel"
)

// kafkaHeaderCarrier adapts Kafka message headers to the OpenTelemetry
// TextMapCarrier interface. It is used to inject traceparent/tracestate into
// produced messages and to extract them from consumed ones, so one trace
// survives the asynchronous hop through the broker.
type kafkaHeaderCarrier struct {
	headers []kafka.Header
}

func (c *kafkaHeaderCarrier) Get(key string) string {
	for i := range c.headers {
		if strings.EqualFold(c.headers[i].Key, key) {
			return string(c.headers[i].Value)
		}
	}

	return ""
}

func (c *kafkaHeaderCarrier) Set(key, value string) {
	for i := range c.headers {
		if strings.EqualFold(c.headers[i].Key, key) {
			c.headers[i].Value = []byte(value)
			return
		}
	}

	c.headers = append(c.headers, kafka.Header{Key: key, Value: []byte(value)})
}

func (c *kafkaHeaderCarrier) Keys() []string {
	keys := make([]string, 0, len(c.headers))
	for i := range c.headers {
		keys = append(keys, c.headers[i].Key)
	}

	return keys
}

// injectTraceHeaders returns the message headers with the current trace
// context injected. The input slice is not mutated.
func injectTraceHeaders(ctx context.Context) []kafka.Header {
	carrier := &kafkaHeaderCarrier{}
	otel.GetTextMapPropagator().Inject(ctx, carrier)

	return carrier.headers
}

// extractTraceHeaders rebuilds the trace context that the producer injected.
func extractTraceHeaders(ctx context.Context, headers []kafka.Header) context.Context {
	if len(headers) == 0 {
		return ctx
	}

	carrier := &kafkaHeaderCarrier{headers: headers}

	return otel.GetTextMapPropagator().Extract(ctx, carrier)
}
