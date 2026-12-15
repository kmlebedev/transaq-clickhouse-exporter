package main

import (
	"context"
	"sync"
	"testing"
	"time"
)

func TestLatencyFormat(t *testing.T) {
	got := formatLatency([]time.Duration{
		10 * time.Millisecond,
		30 * time.Millisecond,
		20 * time.Millisecond,
		50 * time.Millisecond,
	})
	want := "[p50=20.00 p95=50.00 p99=50.00 max=50.00]"
	if got != want {
		t.Fatalf("formatLatency=%q want=%q", got, want)
	}
	if got := formatLatency(nil); got != "n/a" {
		t.Fatalf("empty=%q", got)
	}
}

func TestLatencyTracerSampling(t *testing.T) {
	tracer := newLatencyTracer()
	ack := time.Date(2026, time.December, 15, 10, 0, 1, 0, moscowLocation)
	received := ack.Add(-100 * time.Millisecond)
	row := tradeRow{
		Time:       ack.Add(-2 * time.Second),
		ReceivedAt: received,
		EnqueuedAt: received.Add(10 * time.Millisecond),
	}
	tracer.Observe([]tradeRow{row}, ack)
	if len(tracer.items) != 1 {
		t.Fatalf("samples=%d", len(tracer.items))
	}
	s := tracer.items[0]
	if s.receiveToAck != 100*time.Millisecond || s.enqueueToAck != 90*time.Millisecond {
		t.Fatalf("sample=%+v", s)
	}
	if !s.hasFeedToReceive || s.feedToReceive != 1900*time.Millisecond {
		t.Fatalf("feed lag=%s", s.feedToReceive)
	}
	tracer.Flush(ack)
	if len(tracer.items) != 1 {
		t.Fatalf("same-window flush dropped %d samples", len(tracer.items))
	}
	tracer.Flush(ack.Add(time.Minute))
	if len(tracer.items) != 0 {
		t.Fatalf("next-window flush left %d samples", len(tracer.items))
	}
	tracer.Observe([]tradeRow{row}, ack.Add(2*time.Minute))
	tracer.FlushAll()
	if len(tracer.items) != 0 {
		t.Fatalf("FlushAll left %d samples", len(tracer.items))
	}
}

func TestLatencyTracerCapsSamplesAndTracksDropped(t *testing.T) {
	oldMax := maxLatencySamplesPerWindow
	maxLatencySamplesPerWindow = 2
	t.Cleanup(func() { maxLatencySamplesPerWindow = oldMax })

	tracer := newLatencyTracer()
	ack := time.Date(2026, time.December, 15, 10, 0, 1, 0, moscowLocation)
	rows := []tradeRow{
		{ReceivedAt: ack.Add(-100 * time.Millisecond), EnqueuedAt: ack.Add(-90 * time.Millisecond)},
		{ReceivedAt: ack.Add(-100 * time.Millisecond), EnqueuedAt: ack.Add(-90 * time.Millisecond)},
		{ReceivedAt: ack.Add(-100 * time.Millisecond), EnqueuedAt: ack.Add(-90 * time.Millisecond)},
	}
	tracer.Observe(rows, ack)
	if len(tracer.items) != 2 || tracer.dropped != 1 {
		t.Fatalf("items=%d dropped=%d, want 2/1", len(tracer.items), tracer.dropped)
	}
	tracer.FlushAll()
	if len(tracer.items) != 0 || tracer.dropped != 0 {
		t.Fatalf("flush left items=%d dropped=%d", len(tracer.items), tracer.dropped)
	}
}

func TestLatencyTracerConcurrentObserveAndFlush(t *testing.T) {
	tracer := newLatencyTracer()
	ack := time.Date(2026, time.December, 15, 10, 0, 1, 0, moscowLocation)
	row := tradeRow{
		Time:       ack.Add(-2 * time.Second),
		ReceivedAt: ack.Add(-100 * time.Millisecond),
		EnqueuedAt: ack.Add(-90 * time.Millisecond),
	}
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				tracer.Observe([]tradeRow{row}, ack)
				tracer.Flush(ack.Add(time.Minute))
			}
		}()
	}
	wg.Wait()
	tracer.FlushAll()
	if len(tracer.items) != 0 {
		t.Fatalf("concurrent flush left %d samples", len(tracer.items))
	}
}

func TestExportConfigDailyAndLatencyFlags(t *testing.T) {
	t.Setenv("EXPORT_DAILY_HISTORY", "true")
	t.Setenv("EXPORT_DAILY_HISTORY_COUNT", "5")
	t.Setenv("EXPORT_LATENCY_TRACE", "1")
	cfg := exportConfigFromEnv()
	if !cfg.DailyHistory || cfg.DailyHistoryCnt != 5 || !cfg.LatencyTrace {
		t.Fatalf("cfg=%+v", cfg)
	}
	t.Setenv("EXPORT_DAILY_HISTORY", "false")
	t.Setenv("EXPORT_DAILY_HISTORY_COUNT", "70000")
	t.Setenv("EXPORT_LATENCY_TRACE", "")
	cfg = exportConfigFromEnv()
	if cfg.DailyHistory || cfg.DailyHistoryCnt != defaultDailyHistoryCount || cfg.LatencyTrace {
		t.Fatalf("bounded cfg=%+v", cfg)
	}
	t.Setenv("EXPORT_DAILY_HISTORY_COUNT", "1")
	if got := exportConfigFromEnv().DailyHistoryCnt; got != defaultDailyHistoryCount {
		t.Fatalf("count=1 accepted: %d", got)
	}
}

func TestWaitDailyHistoryTrigger(t *testing.T) {
	trigger, unregister := registerDailyHistoryTrigger()
	defer unregister()
	started := time.Now()
	go func() {
		time.Sleep(10 * time.Millisecond)
		triggerDailyHistory()
	}()
	if _, err := waitDailyHistory(context.Background(), time.Hour, trigger, nil); err != nil {
		t.Fatal(err)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("trigger wait took %s", time.Since(started))
	}
}

func TestNativeHistoryConcurrencyFromEnv(t *testing.T) {
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "")
	if got, err := nativeHistoryConcurrencyFromEnv(); err != nil || got != 0 {
		t.Fatalf("default=%d err=%v", got, err)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "2")
	if got, err := nativeHistoryConcurrencyFromEnv(); err != nil || got != 2 {
		t.Fatalf("set=%d err=%v", got, err)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "-1")
	if got, err := nativeHistoryConcurrencyFromEnv(); err != nil || got != -1 {
		t.Fatalf("unlimited=%d err=%v", got, err)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "-2")
	if _, err := nativeHistoryConcurrencyFromEnv(); err == nil {
		t.Fatal("bad concurrency accepted")
	}
}
