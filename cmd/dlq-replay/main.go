// Command dlq-replay republishes messages from a dead-letter topic to their
// original event topic. It is intentionally a small operational CLI, not an
// HTTP endpoint: replay is an admin action with a dry-run mode.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/edamasop/messaging"
	"github.com/segmentio/kafka-go"
)

func main() {
	var (
		brokers = flag.String("brokers", "localhost:9092", "comma-separated Kafka brokers")
		dlq     = flag.String("dlq", "", "DLQ topic, for example order-service.dlq")
		target  = flag.String("target", "", "target topic; defaults to DLQ topic without .dlq")
		limit   = flag.Int("limit", 100, "maximum messages to replay")
		dryRun  = flag.Bool("dry-run", false, "print messages without publishing")
	)
	flag.Parse()

	if *dlq == "" {
		fmt.Fprintln(os.Stderr, "-dlq is required")
		os.Exit(2)
	}
	if *target == "" {
		*target = strings.TrimSuffix(*dlq, ".dlq")
	}
	if *target == *dlq {
		fmt.Fprintln(os.Stderr, "-target is required when the DLQ topic does not end in .dlq")
		os.Exit(2)
	}

	reader := kafka.NewReader(kafka.ReaderConfig{
		Brokers:     split(*brokers),
		Topic:       *dlq,
		Partition:   0,
		MinBytes:    1,
		MaxBytes:    10 << 20,
		MaxWait:     time.Second,
		StartOffset: kafka.FirstOffset,
	})
	defer reader.Close()

	var writer *kafka.Writer
	if !*dryRun {
		writer = &kafka.Writer{
			Addr:         kafka.TCP(split(*brokers)...),
			Topic:        *target,
			Balancer:     &kafka.Hash{},
			RequiredAcks: kafka.RequireAll,
		}
		defer writer.Close()
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	replayed := 0
	for replayed < *limit {
		message, err := reader.ReadMessage(ctx)
		if err != nil {
			if ctx.Err() == context.DeadlineExceeded {
				break
			}
			fmt.Fprintf(os.Stderr, "read DLQ: %v\n", err)
			break
		}

		event, err := extractEvent(message.Value)
		if err != nil {
			fmt.Fprintf(os.Stderr, "skip offset %d: %v\n", message.Offset, err)
			continue
		}

		if *dryRun {
			fmt.Printf("dry-run offset=%d type=%s id=%s\n", message.Offset, event.Type, event.ID)
			replayed++
			continue
		}

		payload, err := json.Marshal(event)
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal offset %d: %v\n", message.Offset, err)
			continue
		}

		if err := writer.WriteMessages(ctx, kafka.Message{
			Key:   message.Key,
			Value: payload,
			Time:  time.Now(),
		}); err != nil {
			fmt.Fprintf(os.Stderr, "publish offset %d: %v\n", message.Offset, err)
			break
		}

		fmt.Printf("replayed offset=%d type=%s id=%s\n", message.Offset, event.Type, event.ID)
		replayed++
	}

	fmt.Printf("done: %d message(s) from %s to %s\n", replayed, *dlq, *target)
}

func extractEvent(value []byte) (messaging.Event, error) {
	var dlq messaging.DLQMessage
	if err := json.Unmarshal(value, &dlq); err != nil {
		return messaging.Event{}, err
	}

	if dlq.OriginalEvent.Type != "" {
		return dlq.OriginalEvent, nil
	}
	if len(dlq.RawMessage) == 0 {
		return messaging.Event{}, fmt.Errorf("DLQ message has no original event")
	}

	var event messaging.Event
	if err := json.Unmarshal(dlq.RawMessage, &event); err != nil {
		return messaging.Event{}, err
	}
	if event.Type == "" {
		return messaging.Event{}, fmt.Errorf("original event has no type")
	}
	return event, nil
}

func split(raw string) []string {
	var out []string
	for _, part := range strings.Split(raw, ",") {
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}
