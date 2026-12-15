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

type dailyWrite struct {
	code   string
	period int
	items  []Candle
}

func recordDailyWrites(mu *sync.Mutex, writes *[]dailyWrite) func(string, int, []Candle) {
	return func(code string, period int, items []Candle) {
		mu.Lock()
		defer mu.Unlock()
		*writes = append(*writes, dailyWrite{code, period, items})
	}
}

// Пишутся все завершённые дни с торгами: неликвидная облигация сохраняет
// последнюю известную цену, а сегодняшняя незавершённая свеча не пишется.
func TestWriteCompletedDailyCandles(t *testing.T) {
	kind := CandleKind{ID: 5, Period: 86400, Name: "1 день"}
	var mu sync.Mutex
	var writes []dailyWrite
	write := recordDailyWrites(&mu, &writes)

	rows, last := writeCompletedDailyCandles(
		Security{Board: "TQBR", SecCode: "SBER"},
		[]Candle{
			{Time: mskDate(2026, time.December, 12), Volume: 70},
			{Time: mskDate(2026, time.December, 14), Volume: 100},
			{Time: mskDate(2026, time.December, 15), Volume: 10},
		},
		"2026-12-15", kind, write,
	)
	if rows != 2 || last != "2026-12-14" {
		t.Fatalf("SBER rows=%d last=%q", rows, last)
	}

	rows, last = writeCompletedDailyCandles(
		Security{Board: "TQOB", SecCode: "SU26238RMFS9"},
		[]Candle{{Time: mskDate(2026, time.November, 20), Volume: 50}},
		"2026-12-15", kind, write,
	)
	if rows != 1 || last != "2026-11-20" {
		t.Fatalf("illiquid bond rows=%d last=%q", rows, last)
	}

	rows, last = writeCompletedDailyCandles(
		Security{Board: "TQBR", SecCode: "GAZP"},
		[]Candle{
			{Volume: 10},
			{Time: mskDate(2026, time.December, 14), Volume: 0},
			{Time: mskDate(2026, time.December, 15), Volume: 10},
		},
		"2026-12-15", kind, write,
	)
	if rows != 0 || last != "" {
		t.Fatalf("GAZP rows=%d last=%q", rows, last)
	}

	if len(writes) != 2 || writes[0].code != "SBER" || writes[0].period != 5 || len(writes[0].items) != 2 ||
		writes[1].code != "SU26238RMFS9" {
		t.Fatalf("writes=%+v", writes)
	}
}

func TestDailyHistoryStatsSummary(t *testing.T) {
	stats := newDailyHistoryStats()
	stats.last[Symbol{Board: "TQBR", SecCode: "SBER"}] = "2026-12-14"
	stats.last[Symbol{Board: "TQBR", SecCode: "GAZP"}] = "2026-12-14"
	stats.last[Symbol{Board: "TQOB", SecCode: "SU26238RMFS9"}] = "2026-11-20"
	stats.last[Symbol{Board: "TQCB", SecCode: "RU000A0"}] = "2026-12-08"
	stats.last[Symbol{Board: "TQBR", SecCode: "NEW"}] = ""
	got := stats.summary("2026-12-15")
	want := dailyHistorySummary{latest: "2026-12-14", onLatest: 2, stale7d: 2, stale30d: 0, noTrades: 1}
	if got != want {
		t.Fatalf("summary=%+v want=%+v", got, want)
	}
	stats.last[Symbol{Board: "TQCB", SecCode: "RU000A1"}] = "2026-11-15"
	if got := stats.summary("2026-12-15"); got.stale7d != 3 || got.stale30d != 1 {
		t.Fatalf("summary=%+v", got)
	}
}

func dailyTestNow() time.Time { return mskDate(2026, time.December, 15).Add(12 * time.Hour) }

type dailyFakeHistorySource struct {
	mu       sync.Mutex
	byCode   map[string][]Candle
	fail     map[string]error
	requests map[string]int
	active   atomic.Int32
	peak     atomic.Int32
	delays   map[string]time.Duration
	cancels  atomic.Int32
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
	if s.requests == nil {
		s.requests = make(map[string]int)
	}
	s.requests[req.Symbol.SecCode]++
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
	stats, failed := fetchDailyHistory(
		context.Background(), source, candidates, CandleKind{ID: 5}, 3, time.Second, historyWorkerCount,
		dailyTestNow, func(string, int, []Candle) {},
	)
	if stats.ok != 1 || stats.rows != 1 || len(failed) != 1 || failed[0].SecCode != "GAZP" {
		t.Fatalf("ok=%d rows=%d failed=%+v", stats.ok, stats.rows, failed)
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
	stats, failed := fetchDailyHistory(
		context.Background(),
		source,
		[]Security{{SecID: 1, Board: "TQBR", SecCode: "SBER"}},
		CandleKind{ID: 5},
		3,
		10*time.Millisecond,
		historyWorkerCount,
		dailyTestNow,
		func(string, int, []Candle) {},
	)
	if stats.ok != 0 || len(failed) != 1 {
		t.Fatalf("ok=%d failed=%d", stats.ok, len(failed))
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
	fetchDailyHistory(
		context.Background(), source, candidates, CandleKind{ID: 5}, 3, time.Second, historyWorkerCount,
		dailyTestNow, func(string, int, []Candle) {},
	)
	if peak := source.peak.Load(); peak > historyWorkerCount {
		t.Fatalf("peak concurrency=%d > %d", peak, historyWorkerCount)
	}
	source.mu.Lock()
	defer source.mu.Unlock()
	if len(source.requests) != len(candidates) {
		t.Fatalf("requested %d unique securities, want %d: %v", len(source.requests), len(candidates), source.requests)
	}
	for _, security := range candidates {
		if source.requests[security.SecCode] != 1 {
			t.Fatalf("%s requests = %d, want 1", security.SecCode, source.requests[security.SecCode])
		}
	}
}

func TestDailyHistoryCandidatesAddDeduplicates(t *testing.T) {
	candidates := newDailyHistoryCandidates([]Security{
		{SecID: 1, Board: "TQBR", SecCode: "SBER"},
	})
	if candidates.add([]Security{
		{SecID: 1, Board: "TQBR", SecCode: "SBER"},
		{SecID: 2, Board: "TQBR", SecCode: "GAZP"},
	}) != true {
		t.Fatal("new candidate was not added")
	}
	if candidates.add([]Security{{SecID: 2, Board: "TQBR", SecCode: "GAZP"}}) {
		t.Fatal("duplicate candidate reported as added")
	}
	if got := len(candidates.snapshot()); got != 2 {
		t.Fatalf("candidates = %d, want 2", got)
	}
}

type rolloverHistorySource struct {
	day       atomic.Int32
	bCalls    atomic.Int32
	sberCalls atomic.Int32
}

func (s *rolloverHistorySource) History(_ context.Context, req HistoryRequest) ([]Candle, error) {
	if req.Symbol.SecCode == "SBER" {
		s.sberCalls.Add(1)
	}
	if s.day.Load() == 1 && req.Symbol.SecCode == "GAZP" {
		if s.bCalls.Add(1) == 2*historyRequestAttempts {
			s.day.Store(2)
		}
		return nil, errors.New("transient")
	}
	if s.day.Load() == 1 {
		return []Candle{{Time: mskDate(2026, time.December, 14), Volume: 100}}, nil
	}
	return []Candle{{Time: mskDate(2026, time.December, 15), Volume: 200}}, nil
}

func TestRunDailyHistoryLoopResetsForcedDateOnDayChange(t *testing.T) {
	oldRetry := historyRetryBase
	historyRetryBase = time.Millisecond
	t.Cleanup(func() { historyRetryBase = oldRetry })

	source := &rolloverHistorySource{}
	source.day.Store(1)
	day1 := mskDate(2026, time.December, 15).Add(10 * time.Hour)
	day2 := mskDate(2026, time.December, 16).Add(1 * time.Hour)
	now := func() time.Time {
		if source.day.Load() == 1 {
			return day1
		}
		return day2
	}
	trigger := make(chan struct{}, 1)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	candidates := newDailyHistoryCandidates([]Security{
		{SecID: 1, Board: "TQBR", SecCode: "SBER"},
		{SecID: 2, Board: "TQBR", SecCode: "GAZP"},
	})
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				candidates.notify()
			}
		}
	}()
	var mu sync.Mutex
	writes := make(map[string][]Candle)
	done := make(chan struct{})
	go func() {
		defer close(done)
		runDailyHistoryLoop(
			ctx,
			source,
			candidates,
			CandleKind{ID: 5, Period: 86400},
			3,
			time.Second,
			now,
			trigger,
			func(code string, _ int, items []Candle) {
				mu.Lock()
				writes[code] = append(writes[code], items...)
				day2Writes := len(writes["SBER"]) + len(writes["GAZP"])
				mu.Unlock()
				if day2Writes == 3 {
					cancel()
				}
			},
			historyWorkerCount,
		)
	}()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("daily history loop did not finish day rollover scenario")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(writes["SBER"]) != 2 || len(writes["GAZP"]) != 1 {
		t.Fatalf("writes=%v", writes)
	}
	if got := historyDateKey(writes["GAZP"][0].Time); got != "2026-12-15" {
		t.Fatalf("GAZP written for %s, want 2026-12-15 after rollover", got)
	}
	if got := historyDateKey(writes["SBER"][1].Time); got != "2026-12-15" {
		t.Fatalf("SBER second write for %s, want 2026-12-15", got)
	}
	if got := source.sberCalls.Load(); got != 2 {
		t.Fatalf("SBER requests = %d, want 2 (initial + after rollover, no full retry)", got)
	}
}

// Ответ пишется сразу, не дожидаясь медленного хвоста пачки: отмена или
// зависший запрос не теряют уже полученные цены (3000+ облигаций не
// укладываются в одно окно).
func TestFetchDailyHistoryWritesBeforeSlowTail(t *testing.T) {
	source := &dailyFakeHistorySource{
		byCode: map[string][]Candle{
			"SBER": {{Time: mskDate(2026, time.December, 14), Volume: 1}},
		},
		delays: map[string]time.Duration{"GAZP": 5 * time.Second},
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	written := make(chan string, 2)
	done := make(chan struct{})
	go func() {
		defer close(done)
		fetchDailyHistory(
			ctx, source,
			[]Security{{SecID: 2, Board: "TQBR", SecCode: "GAZP"}, {SecID: 1, Board: "TQBR", SecCode: "SBER"}},
			CandleKind{ID: 5, Period: 86400}, 3, 10*time.Second, 2, dailyTestNow,
			func(code string, _ int, _ []Candle) { written <- code },
		)
	}()
	select {
	case code := <-written:
		if code != "SBER" {
			t.Fatalf("written %s, want SBER", code)
		}
	case <-time.After(time.Second):
		t.Fatal("SBER was not written while GAZP is still pending")
	}
	cancel()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("fetch did not stop on cancel")
	}
}

type emptySeriesSource struct {
	sberCalls atomic.Int32
	gazpCalls atomic.Int32
	gazpErr   error // nil: GAZP answers with an empty series
}

func (s *emptySeriesSource) History(_ context.Context, req HistoryRequest) ([]Candle, error) {
	if req.Symbol.SecCode == "GAZP" {
		s.gazpCalls.Add(1)
		return nil, s.gazpErr
	}
	s.sberCalls.Add(1)
	return []Candle{{Time: mskDate(2026, time.December, 14), Volume: 100}}, nil
}

func runDailyLoopScenario(t *testing.T, source *emptySeriesSource) (wait func(gazpCalls int32), writes *atomic.Int32) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	candidates := newDailyHistoryCandidates([]Security{
		{SecID: 1, Board: "TQBR", SecCode: "SBER"},
		{SecID: 2, Board: "TQBR", SecCode: "GAZP"},
	})
	go func() {
		ticker := time.NewTicker(time.Millisecond)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				candidates.notify()
			}
		}
	}()
	writes = &atomic.Int32{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		runDailyHistoryLoop(
			ctx,
			source,
			candidates,
			CandleKind{ID: 5, Period: 86400},
			3,
			time.Second,
			func() time.Time { return mskDate(2026, time.December, 15).Add(12 * time.Hour) },
			make(chan struct{}, 1),
			func(string, int, []Candle) { writes.Add(1) },
			historyWorkerCount,
		)
	}()
	t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Error("daily history loop did not stop")
		}
	})
	return func(gazpCalls int32) {
		deadline := time.Now().Add(2 * time.Second)
		for source.gazpCalls.Load() < gazpCalls && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		time.Sleep(50 * time.Millisecond)
	}, writes
}

func TestRunDailyHistoryLoopGivesUpRepeatedFailures(t *testing.T) {
	oldMax, oldRetry := dailyHistoryMaxFailures, historyRetryBase
	dailyHistoryMaxFailures, historyRetryBase = 2, time.Millisecond
	t.Cleanup(func() { dailyHistoryMaxFailures, historyRetryBase = oldMax, oldRetry })

	source := &emptySeriesSource{gazpErr: errors.New("transient")}
	wait, writes := runDailyLoopScenario(t, source)
	want := int32(2 * historyRequestAttempts)
	wait(want)
	if source.sberCalls.Load() != 1 || source.gazpCalls.Load() != want || writes.Load() != 1 {
		t.Fatalf("sber=%d gazp=%d writes=%d, want 1/%d/1",
			source.sberCalls.Load(), source.gazpCalls.Load(), writes.Load(), want)
	}
}

// Пустая серия (бумага ни разу не торговалась) — ответ, а не ошибка: один
// запрос в день без повторов.
func TestRunDailyHistoryLoopEmptySeriesAskedOncePerDay(t *testing.T) {
	source := &emptySeriesSource{}
	wait, writes := runDailyLoopScenario(t, source)
	wait(1)
	if source.sberCalls.Load() != 1 || source.gazpCalls.Load() != 1 || writes.Load() != 1 {
		t.Fatalf("sber=%d gazp=%d writes=%d, want 1/1/1",
			source.sberCalls.Load(), source.gazpCalls.Load(), writes.Load())
	}
}

func TestHistoryWorkerAllocation(t *testing.T) {
	cases := []struct {
		limit     int
		regular   bool
		daily     bool
		wantReg   int
		wantDaily int
	}{
		{limit: 0, regular: true, daily: true, wantReg: 4, wantDaily: 4},
		{limit: 4, regular: true, daily: true, wantReg: 2, wantDaily: 2},
		{limit: 3, regular: true, daily: true, wantReg: 2, wantDaily: 1},
		{limit: 2, regular: true, daily: true, wantReg: 1, wantDaily: 1},
		{limit: 1, regular: true, daily: true, wantReg: 1, wantDaily: 1},
		{limit: 10, regular: true, daily: true, wantReg: 4, wantDaily: 4},
		{limit: 4, regular: true, daily: false, wantReg: 4, wantDaily: 4},
		{limit: 4, regular: false, daily: true, wantReg: 4, wantDaily: 4},
		{limit: 2, regular: false, daily: true, wantReg: 4, wantDaily: 2},
	}
	for _, tc := range cases {
		regular, daily := historyWorkerAllocation(tc.limit, tc.regular, tc.daily)
		if regular != tc.wantReg || daily != tc.wantDaily {
			t.Fatalf(
				"limit=%d regular=%v daily=%v: got %d/%d, want %d/%d",
				tc.limit, tc.regular, tc.daily, regular, daily, tc.wantReg, tc.wantDaily,
			)
		}
	}
}

func TestHistorySessionConcurrencyFromEnv(t *testing.T) {
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "")
	if got := historySessionConcurrency(); got != historyWorkerCount {
		t.Fatalf("default=%d, want %d", got, historyWorkerCount)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "0")
	if got := historySessionConcurrency(); got != historyWorkerCount {
		t.Fatalf("zero=%d, want %d", got, historyWorkerCount)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "2")
	if got := historySessionConcurrency(); got != 2 {
		t.Fatalf("set=%d, want 2", got)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "-1")
	if got := historySessionConcurrency(); got != 0 {
		t.Fatalf("unlimited=%d, want 0", got)
	}
	t.Setenv("TRANSAQ_HISTORY_CONCURRENCY", "bad")
	if got := historySessionConcurrency(); got != historyWorkerCount {
		t.Fatalf("invalid=%d, want %d", got, historyWorkerCount)
	}
}

type blockingHistorySource struct {
	active atomic.Int32
	peak   atomic.Int32
	delay  time.Duration
}

func (s *blockingHistorySource) History(ctx context.Context, _ HistoryRequest) ([]Candle, error) {
	now := s.active.Add(1)
	for {
		peak := s.peak.Load()
		if now <= peak || s.peak.CompareAndSwap(peak, now) {
			break
		}
	}
	defer s.active.Add(-1)
	select {
	case <-time.After(s.delay):
		return nil, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func TestLimitedHistorySourceBoundsSharedConcurrency(t *testing.T) {
	inner := &blockingHistorySource{delay: 20 * time.Millisecond}
	source := newLimitedHistorySource(inner, 2)
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if _, err := source.History(context.Background(), HistoryRequest{}); err != nil {
				t.Errorf("History: %v", err)
			}
		}()
	}
	wg.Wait()
	if peak := inner.peak.Load(); peak > 2 || peak == 0 {
		t.Fatalf("peak concurrency=%d, want 1..2", peak)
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
