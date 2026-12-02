// Package logging ships structured logrus entries to Loki.
//
// It is deliberately in-process: the services run natively on the MacBook,
// while Loki runs on the lab host, so a sidecar/agent on the Mac would be one
// more thing to keep alive. Logs continue to go to stdout/files; the hook only
// adds a best-effort copy to Loki for cross-service search and trace linking.
package logging

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/sirupsen/logrus"
)

const (
	batchSize     = 256
	flushInterval = time.Second
	queueSize     = 2048
)

type record struct {
	timestamp int64
	level     string
	line      []byte
}

type lokiStream struct {
	Stream map[string]string `json:"stream"`
	Values [][]string        `json:"values"`
}

// LokiHook is a logrus hook that batches entries and pushes them to Loki's
// HTTP API. Fire never blocks: when the queue is full the entry is dropped
// rather than slowing down the request path.
type LokiHook struct {
	pushURL string
	service string
	client  *http.Client

	queue chan record
	stop  chan struct{}
	done  chan struct{}

	closeOnce sync.Once
}

func NewLokiHook(baseURL, service string) *LokiHook {
	pushURL := strings.TrimRight(baseURL, "/")
	if !strings.HasSuffix(pushURL, "/loki/api/v1/push") {
		pushURL += "/loki/api/v1/push"
	}

	hook := &LokiHook{
		pushURL: pushURL,
		service: service,
		client:  &http.Client{Timeout: 5 * time.Second},
		queue:   make(chan record, queueSize),
		stop:    make(chan struct{}),
		done:    make(chan struct{}),
	}

	go hook.run()

	return hook
}

func (h *LokiHook) Levels() []logrus.Level {
	return logrus.AllLevels
}

func (h *LokiHook) Fire(entry *logrus.Entry) error {
	payload := make(map[string]any, len(entry.Data)+4)
	for key, value := range entry.Data {
		payload[key] = value
	}
	payload["time"] = entry.Time.UTC().Format(time.RFC3339Nano)
	payload["level"] = entry.Level.String()
	payload["msg"] = entry.Message
	payload["service"] = h.service

	line, err := json.Marshal(payload)
	if err != nil {
		return nil
	}

	select {
	case h.queue <- record{
		timestamp: entry.Time.UnixNano(),
		level:     entry.Level.String(),
		line:      line,
	}:
	default:
		// Loki being unavailable must never apply backpressure to the service.
	}

	return nil
}

// Close flushes the queue (best effort) and stops the background worker.
func (h *LokiHook) Close() {
	h.closeOnce.Do(func() {
		close(h.stop)
		<-h.done
	})
}

func (h *LokiHook) run() {
	defer close(h.done)

	ticker := time.NewTicker(flushInterval)
	defer ticker.Stop()

	batch := make([]record, 0, batchSize)
	flush := func() {
		if len(batch) == 0 {
			return
		}

		h.push(batch)
		batch = batch[:0]
	}

	for {
		select {
		case entry := <-h.queue:
			batch = append(batch, entry)
			if len(batch) >= batchSize {
				flush()
			}
		case <-ticker.C:
			flush()
		case <-h.stop:
			for {
				select {
				case entry := <-h.queue:
					batch = append(batch, entry)
					if len(batch) >= batchSize {
						flush()
					}
				default:
					flush()
					return
				}
			}
		}
	}
}

func (h *LokiHook) push(batch []record) {
	streams := make(map[string]*lokiStream)

	for _, entry := range batch {
		stream := streams[entry.level]
		if stream == nil {
			stream = &lokiStream{Stream: map[string]string{
				"job":     "edamsop",
				"service": h.service,
				"level":   entry.level,
			}}
			streams[entry.level] = stream
		}

		stream.Values = append(stream.Values, []string{
			strconv.FormatInt(entry.timestamp, 10),
			string(entry.line),
		})
	}

	payload := struct {
		Streams []*lokiStream `json:"streams"`
	}{Streams: make([]*lokiStream, 0, len(streams))}
	for _, stream := range streams {
		payload.Streams = append(payload.Streams, stream)
	}

	body, err := json.Marshal(payload)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loki hook: marshal batch: %v\n", err)
		return
	}

	request, err := http.NewRequest(http.MethodPost, h.pushURL, bytes.NewReader(body))
	if err != nil {
		fmt.Fprintf(os.Stderr, "loki hook: build request: %v\n", err)
		return
	}
	request.Header.Set("Content-Type", "application/json")

	response, err := h.client.Do(request)
	if err != nil {
		fmt.Fprintf(os.Stderr, "loki hook: push failed: %v\n", err)
		return
	}
	defer response.Body.Close()
	_, _ = io.Copy(io.Discard, response.Body)

	if response.StatusCode < 200 || response.StatusCode >= 300 {
		fmt.Fprintf(os.Stderr, "loki hook: push returned %s\n", response.Status)
	}
}
