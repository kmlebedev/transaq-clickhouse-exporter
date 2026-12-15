package main

import (
	"fmt"
	"math"
	"sort"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

type latencySample struct {
	feedToReceive    time.Duration
	receiveToEnqueue time.Duration
	receiveToAck     time.Duration
	enqueueToAck     time.Duration
	hasFeedToReceive bool
}

var maxLatencySamplesPerWindow = 50000

type latencyTracer struct {
	mu      sync.Mutex
	window  time.Time
	items   []latencySample
	dropped int
}

func newLatencyTracer() *latencyTracer {
	return &latencyTracer{}
}

func (t *latencyTracer) Observe(rows []tradeRow, ackAt time.Time) {
	if t == nil {
		return
	}
	window := ackAt.UTC().Truncate(time.Minute)
	t.mu.Lock()
	if !t.window.IsZero() && window.After(t.window) {
		t.flushLocked()
	}
	if t.window.IsZero() {
		t.window = window
	}
	for _, row := range rows {
		received := row.ReceivedAt
		if received.IsZero() {
			received = row.EnqueuedAt
		}
		enqueued := row.EnqueuedAt
		if enqueued.IsZero() {
			enqueued = received
		}
		if received.IsZero() {
			continue
		}
		sample := latencySample{
			receiveToEnqueue: enqueued.Sub(received),
			receiveToAck:     ackAt.Sub(received),
			enqueueToAck:     ackAt.Sub(enqueued),
		}
		if !row.Time.IsZero() {
			sample.feedToReceive = received.Sub(row.Time)
			sample.hasFeedToReceive = true
		}
		if len(t.items) < maxLatencySamplesPerWindow {
			t.items = append(t.items, sample)
		} else {
			t.dropped++
		}
	}
	t.mu.Unlock()
}

func (t *latencyTracer) Flush(now time.Time) {
	if t == nil {
		return
	}
	window := now.UTC().Truncate(time.Minute)
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.window.IsZero() || !window.After(t.window) {
		return
	}
	t.flushLocked()
}

func (t *latencyTracer) FlushAll() {
	if t == nil {
		return
	}
	t.mu.Lock()
	t.flushLocked()
	t.mu.Unlock()
}

func (t *latencyTracer) flushLocked() {
	if len(t.items) == 0 {
		t.window = time.Time{}
		t.dropped = 0
		return
	}
	items := t.items
	window := t.window
	dropped := t.dropped
	t.items = nil
	t.window = time.Time{}
	t.dropped = 0

	var feed, receiveToEnqueue, receiveToAck, enqueueToAck []time.Duration
	for _, item := range items {
		if item.hasFeedToReceive {
			feed = append(feed, item.feedToReceive)
		}
		receiveToEnqueue = append(receiveToEnqueue, item.receiveToEnqueue)
		receiveToAck = append(receiveToAck, item.receiveToAck)
		enqueueToAck = append(enqueueToAck, item.enqueueToAck)
	}
	log.Infof(
		"LATENCY live_trades window=%s count=%d dropped=%d feed_recv_ms=%s recv_enqueue_ms=%s receive_ack_ms=%s enqueue_ack_ms=%s",
		window.In(moscowLocation).Format(time.RFC3339),
		len(items),
		dropped,
		formatLatency(feed),
		formatLatency(receiveToEnqueue),
		formatLatency(receiveToAck),
		formatLatency(enqueueToAck),
	)
}

func formatLatency(values []time.Duration) string {
	if len(values) == 0 {
		return "n/a"
	}
	sorted := append([]time.Duration(nil), values...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	ms := func(v time.Duration) float64 { return float64(v) / float64(time.Millisecond) }
	return fmt.Sprintf(
		"[p50=%.2f p95=%.2f p99=%.2f max=%.2f]",
		ms(percentile(sorted, 0.50)),
		ms(percentile(sorted, 0.95)),
		ms(percentile(sorted, 0.99)),
		ms(sorted[len(sorted)-1]),
	)
}

func percentile(sorted []time.Duration, q float64) time.Duration {
	if len(sorted) == 0 {
		return 0
	}
	index := int(math.Ceil(float64(len(sorted))*q)) - 1
	if index < 0 {
		index = 0
	}
	if index >= len(sorted) {
		index = len(sorted) - 1
	}
	return sorted[index]
}
