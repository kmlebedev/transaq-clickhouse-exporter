package main

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func mskDate(year int, month time.Month, day int) time.Time {
	return time.Date(year, month, day, 0, 0, 0, 0, moscowLocation)
}

func TestSelectDailyHistoryUsesLastCompletedDateAndPositiveVolume(t *testing.T) {
	kind := CandleKind{ID: 5, Period: 86400, Name: "1 день"}
	responses := []dailyHistoryResponse{
		{
			security: Security{Board: "TQBR", SecCode: "SBER"},
			candles: []Candle{
				{Time: mskDate(2026, time.December, 15), Volume: 10},
				{Time: mskDate(2026, time.December, 14), Volume: 100},
			},
		},
		{
			security: Security{Board: "TQBR", SecCode: "GAZP"},
			candles: []Candle{
				{Time: mskDate(2026, time.December, 15), Volume: 10},
				{Time: mskDate(2026, time.December, 14), Volume: 0},
			},
		},
		{
			security: Security{Board: "TQOB", SecCode: "SU26238RMFS9"},
			candles: []Candle{
				{Time: mskDate(2026, time.December, 11), Volume: 50},
			},
		},
	}
	var writes []struct {
		code   string
		period int
		items  []Candle
	}
	now := mskDate(2026, time.December, 15).Add(11 * time.Hour)
	target, loaded, _ := selectDailyHistory(responses, now, "", kind, func(code string, period int, items []Candle) {
		writes = append(writes, struct {
			code   string
			period int
			items  []Candle
		}{code, period, items})
	})
	if target != "2026-12-14" || loaded != 1 {
		t.Fatalf("target=%q loaded=%d", target, loaded)
	}
	if len(writes) != 1 || writes[0].code != "SBER" || writes[0].period != 5 {
		t.Fatalf("writes=%+v", writes)
	}
	if historyDateKey(writes[0].items[0].Time) != target {
		t.Fatalf("candle date=%s want=%s", historyDateKey(writes[0].items[0].Time), target)
	}
}

func TestSelectDailyHistoryHolidayAndWeekend(t *testing.T) {
	responses := []dailyHistoryResponse{{
		security: Security{Board: "FUT", SecCode: "SiZ6"},
		candles: []Candle{
			{Time: mskDate(2026, time.December, 11), Volume: 10},
			{Time: mskDate(2026, time.December, 10), Volume: 20},
		},
	}}
	now := mskDate(2026, time.December, 14).Add(9 * time.Hour)
	target, loaded, _ := selectDailyHistory(responses, now, "", CandleKind{ID: 5}, func(string, int, []Candle) {})
	if target != "2026-12-11" || loaded != 1 {
		t.Fatalf("target=%q loaded=%d", target, loaded)
	}
}

func TestSelectDailyHistoryForcedDateForRetry(t *testing.T) {
	responses := []dailyHistoryResponse{{
		security: Security{Board: "TQBR", SecCode: "SBER"},
		candles:  []Candle{{Time: mskDate(2026, time.December, 14), Volume: 100}},
	}}
	now := mskDate(2026, time.December, 15).Add(9 * time.Hour)
	target, loaded, _ := selectDailyHistory(responses, now, "2026-12-11", CandleKind{ID: 5}, func(string, int, []Candle) {})
	if target != "2026-12-11" || loaded != 0 {
		t.Fatalf("forced target=%q loaded=%d", target, loaded)
	}
}

type dailyFakeHistorySource struct {
	mu      sync.Mutex
	byCode  map[string][]Candle
	fail    map[string]error
	active  atomic.Int32
	peak    atomic.Int32
	delays  map[string]time.Duration
	cancels atomic.Int32
}

func (s *dailyFakeHistorySource) History(ctx context.Context, req HistoryRequest) ([]Candle, error) {
	now := s.active.Add(1)
	for {
		peak := s.peak.Load()
		if now <= peak || s.peak.CompareAndSwap(peak, now) {
			break
		}
	}
	defer s.active.Add(-1)
	if delay := s.delays[req.Symbol.SecCode]; delay > 0 {
		select {
		case <-time.After(delay):
		case <-ctx.Done():
			s.cancels.Add(1)
			return nil, ctx.Err()
		}
	}
	s.mu.Lock()
	err := s.fail[req.Symbol.SecCode]
	candles := s.byCode[req.Symbol.SecCode]
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	if candles == nil {
		select {
		case <-ctx.Done():
			s.cancels.Add(1)
			return nil, ctx.Err()
		default:
		}
	}
	return candles, nil
}

func TestFetchDailyHistoryRetriesOnlyFailedCandidate(t *testing.T) {
	oldRetry := historyRetryBase
	historyRetryBase = time.Millisecond
	t.Cleanup(func() { historyRetryBase = oldRetry })

	candidates := []Security{
		{SecID: 1, Board: "TQBR", SecCode: "SBER"},
		{SecID: 2, Board: "TQBR", SecCode: "GAZP"},
	}
	source := &dailyFakeHistorySource{
		byCode: map[string][]Candle{
			"SBER": {{Time: mskDate(2026, time.December, 14), Volume: 1}},
		},
		fail: map[string]error{"GAZP": errors.New("timeout")},
	}
	responses, failed := fetchDailyHistory(
		context.Background(), source, candidates, CandleKind{ID: 5}, 3, time.Second,
	)
	if len(responses) != 1 || len(failed) != 1 || failed[0].SecCode != "GAZP" {
		t.Fatalf("responses=%d failed=%+v", len(responses), failed)
	}
}

func TestFetchDailyHistoryTimesOutAndCancelsStuckRequest(t *testing.T) {
	oldRetry := historyRetryBase
	historyRetryBase = time.Millisecond
	t.Cleanup(func() { historyRetryBase = oldRetry })

	source := &dailyFakeHistorySource{
		delays: map[string]time.Duration{"SBER": 5 * time.Second},
	}
	started := time.Now()
	responses, failed := fetchDailyHistory(
		context.Background(),
		source,
		[]Security{{SecID: 1, Board: "TQBR", SecCode: "SBER"}},
		CandleKind{ID: 5},
		3,
		10*time.Millisecond,
	)
	if len(responses) != 0 || len(failed) != 1 {
		t.Fatalf("responses=%d failed=%d", len(responses), len(failed))
	}
	if source.cancels.Load() != historyRequestAttempts {
		t.Fatalf("cancels=%d want=%d", source.cancels.Load(), historyRequestAttempts)
	}
	if time.Since(started) > time.Second {
		t.Fatalf("timeout took %s", time.Since(started))
	}
}

func TestFetchDailyHistoryConcurrencyBounded(t *testing.T) {
	oldRetry := historyRetryBase
	historyRetryBase = time.Millisecond
	t.Cleanup(func() { historyRetryBase = oldRetry })

	var candidates []Security
	source := &dailyFakeHistorySource{delays: map[string]time.Duration{}}
	for i := 0; i < 12; i++ {
		code := string(rune('A' + i))
		candidates = append(candidates, Security{SecID: i + 1, Board: "TQBR", SecCode: code})
		source.delays[code] = 20 * time.Millisecond
	}
	fetchDailyHistory(context.Background(), source, candidates, CandleKind{ID: 5}, 3, time.Second)
	if peak := source.peak.Load(); peak > historyWorkerCount {
		t.Fatalf("peak concurrency=%d > %d", peak, historyWorkerCount)
	}
}

func TestDailyCandleKind(t *testing.T) {
	kind, ok := dailyCandleKind([]CandleKind{{ID: 1, Period: 60}, {ID: 5, Period: 86400}})
	if !ok || kind.ID != 5 || kind.Period != 86400 {
		t.Fatalf("kind=%+v ok=%v", kind, ok)
	}
	if _, ok := dailyCandleKind([]CandleKind{{ID: 1, Period: 60}}); ok {
		t.Fatal("daily kind found without 86400")
	}
}
