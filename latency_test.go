package main

import (
	"context"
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
	if len(tracer.items) != 0 {
		t.Fatalf("flush left %d samples", len(tracer.items))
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
}

func TestWaitDailyHistoryTrigger(t *testing.T) {
	select {
	case <-dailyHistoryTrigger:
	default:
	}
	started := time.Now()
	go func() {
		time.Sleep(10 * time.Millisecond)
		triggerDailyHistory()
	}()
	if err := waitDailyHistory(context.Background(), time.Hour); err != nil {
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
