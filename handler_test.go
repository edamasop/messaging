package messaging

import (
	"context"
	"errors"
	"reflect"
	"testing"
)

func TestWithEventAttributes(t *testing.T) {
	handlerErr := errors.New("handler failed")

	tests := []struct {
		name    string
		extract func(Event) []Attribute
		handler EventHandler
		want    HandlerResult
	}{
		{
			name: "merges incoming and result attributes",
			extract: func(Event) []Attribute {
				return []Attribute{{Key: "order.id", Value: int64(42)}}
			},
			handler: func(context.Context, Event) HandlerResult {
				return HandlerResult{Attributes: []Attribute{{Key: "order.status", Value: "PAID"}}}
			},
			want: HandlerResult{Attributes: []Attribute{
				{Key: "order.id", Value: int64(42)},
				{Key: "order.status", Value: "PAID"},
			}},
		},
		{
			name: "keeps attributes when the handler fails",
			extract: func(Event) []Attribute {
				return []Attribute{{Key: "payment.id", Value: int64(7)}}
			},
			handler: func(context.Context, Event) HandlerResult {
				return HandlerResult{Retry: true, Err: handlerErr}
			},
			want: HandlerResult{
				Retry: true,
				Err:   handlerErr,
				Attributes: []Attribute{
					{Key: "payment.id", Value: int64(7)},
				},
			},
		},
		{
			name: "nil extractor leaves result untouched",
			handler: func(context.Context, Event) HandlerResult {
				return HandlerResult{Attributes: []Attribute{{Key: "x", Value: "y"}}}
			},
			want: HandlerResult{Attributes: []Attribute{{Key: "x", Value: "y"}}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := WithEventAttributes(tt.extract, tt.handler)(
				context.Background(),
				Event{ID: "evt-1", Type: "test.event"},
			)

			if !reflect.DeepEqual(got, tt.want) {
				t.Fatalf("result mismatch\n got: %#v\nwant: %#v", got, tt.want)
			}
		})
	}
}

func TestNewEventID(t *testing.T) {
	first := NewEventID()
	second := NewEventID()

	if first == "" || second == "" {
		t.Fatal("event id must not be empty")
	}
	if first == second {
		t.Fatalf("event ids must be unique: %q", first)
	}
	if len(first) != 32 {
		t.Fatalf("unexpected event id length: %d", len(first))
	}
}
