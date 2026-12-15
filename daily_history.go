package main

import (
	"context"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	defaultDailyHistoryCount = 3
	defaultHistoryTimeout    = 30 * time.Second
	historyRequestAttempts   = 3
	dailyHistoryRetryMin     = 30 * time.Second
	dailyHistoryRetryMax     = 15 * time.Minute
)

var (
	historyRetryBase        = 500 * time.Millisecond
	dailyHistoryMaxFailures = 5
)

type dailyHistoryCandidates struct {
	mu    sync.Mutex
	items []Security
	seen  map[Symbol]struct{}
	wake  chan struct{}
}

func newDailyHistoryCandidates(items []Security) *dailyHistoryCandidates {
	candidates := &dailyHistoryCandidates{
		seen: make(map[Symbol]struct{}),
		wake: make(chan struct{}, 1),
	}
	candidates.add(items)
	return candidates
}

func (c *dailyHistoryCandidates) add(items []Security) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	added := false
	for _, security := range items {
		symbol := security.Symbol()
		if _, exists := c.seen[symbol]; exists {
			continue
		}
		c.seen[symbol] = struct{}{}
		c.items = append(c.items, security)
		added = true
	}
	c.mu.Unlock()
	if added {
		c.notify()
	}
	return added
}

func (c *dailyHistoryCandidates) notify() {
	if c == nil {
		return
	}
	select {
	case c.wake <- struct{}{}:
	default:
	}
}

func (c *dailyHistoryCandidates) snapshot() []Security {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]Security(nil), c.items...)
}

func (c *dailyHistoryCandidates) trigger() <-chan struct{} {
	if c == nil {
		return nil
	}
	return c.wake
}

func (c *dailyHistoryCandidates) drainWake() {
	if c == nil {
		return
	}
	for {
		select {
		case <-c.wake:
		default:
			return
		}
	}
}

type dailyHistoryTriggerHub struct {
	mu   sync.Mutex
	subs map[chan struct{}]struct{}
}

var dailyHistoryTriggers = &dailyHistoryTriggerHub{subs: make(map[chan struct{}]struct{})}

func registerDailyHistoryTrigger() (chan struct{}, func()) {
	ch := make(chan struct{}, 1)
	dailyHistoryTriggers.mu.Lock()
	dailyHistoryTriggers.subs[ch] = struct{}{}
	dailyHistoryTriggers.mu.Unlock()
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			dailyHistoryTriggers.mu.Lock()
			delete(dailyHistoryTriggers.subs, ch)
			dailyHistoryTriggers.mu.Unlock()
		})
	}
}

func triggerDailyHistory() {
	dailyHistoryTriggers.mu.Lock()
	defer dailyHistoryTriggers.mu.Unlock()
	for ch := range dailyHistoryTriggers.subs {
		select {
		case ch <- struct{}{}:
		default:
		}
	}
}

func historyDateKey(value time.Time) string {
	return value.In(moscowLocation).Format("2006-01-02")
}

type dailyHistoryWakeReason int

const (
	dailyHistoryWakeTimer dailyHistoryWakeReason = iota
	dailyHistoryWakeRefresh
	dailyHistoryWakeCandidates
)

func waitDailyHistory(
	ctx context.Context,
	delay time.Duration,
	refresh <-chan struct{},
	candidates <-chan struct{},
) (dailyHistoryWakeReason, error) {
	if delay <= 0 {
		delay = 0
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return dailyHistoryWakeTimer, ctx.Err()
	case <-refresh:
		return dailyHistoryWakeRefresh, nil
	case <-candidates:
		return dailyHistoryWakeCandidates, nil
	case <-timer.C:
		return dailyHistoryWakeTimer, nil
	}
}

// dailyHistoryStats summarizes one Moscow day of daily-history work.
type dailyHistoryStats struct {
	ok   int
	rows int
	// last is the newest completed-day candle written per security; empty when
	// the series held no traded completed day.
	last map[Symbol]string
}

func newDailyHistoryStats() dailyHistoryStats {
	return dailyHistoryStats{last: make(map[Symbol]string)}
}

// dailyHistorySummary describes how fresh the written prices are.
type dailyHistorySummary struct {
	latest   string // newest completed traded date across securities
	onLatest int    // securities whose last traded day is latest
	stale7d  int    // last traded day 7+ days before today
	stale30d int    // last traded day 30+ days before today (subset of stale7d)
	noTrades int    // series without a traded completed day
}

// summary reports the freshness of the last known prices relative to today
// (Moscow date key). Stale securities still have a price, only an old one.
func (s dailyHistoryStats) summary(today string) dailyHistorySummary {
	var out dailyHistorySummary
	day, err := time.ParseInLocation("2006-01-02", today, moscowLocation)
	week, month := "", ""
	if err == nil {
		week = historyDateKey(day.AddDate(0, 0, -7))
		month = historyDateKey(day.AddDate(0, 0, -30))
	}
	for _, date := range s.last {
		if date == "" {
			out.noTrades++
			continue
		}
		if date > out.latest {
			out.latest, out.onLatest = date, 0
		}
		if date == out.latest {
			out.onLatest++
		}
		if date <= week {
			out.stale7d++
		}
		if date <= month {
			out.stale30d++
		}
	}
	return out
}

// writeCompletedDailyCandles writes every candle of a completed Moscow day
// (strictly before today) with actual trades. Writing all returned completed
// days, not only the newest one, keeps the last known price of securities
// that did not trade yesterday and fills gaps after a missed day; the
// ReplacingMergeTree key (date, sec_code, period) makes the re-insert
// idempotent.
func writeCompletedDailyCandles(
	security Security,
	candles []Candle,
	today string,
	kind CandleKind,
	write func(secCode string, period int, items []Candle),
) (rows int, last string) {
	items := make([]Candle, 0, len(candles))
	for _, candle := range candles {
		if !validCandleTime(candle.Time) || candle.Volume <= 0 {
			continue
		}
		date := historyDateKey(candle.Time)
		if date >= today {
			continue
		}
		items = append(items, candle)
		if date > last {
			last = date
		}
	}
	if len(items) > 0 {
		write(security.SecCode, kind.ID, items)
	}
	return len(items), last
}

// fetchDailyHistory requests the latest daily series for every candidate and
// writes each response as soon as it arrives, so a slow tail or a cancelled
// context never discards the work already done. Failed candidates are
// returned separately so the next cycle retries only them.
func fetchDailyHistory(
	ctx context.Context,
	source HistorySource,
	candidates []Security,
	kind CandleKind,
	count int,
	timeout time.Duration,
	workers int,
	now func() time.Time,
	write func(secCode string, period int, items []Candle),
) (dailyHistoryStats, []Security) {
	stats := newDailyHistoryStats()
	var failed []Security
	var mu sync.Mutex
	jobs := make(chan Security)
	var wg sync.WaitGroup
	workerCount := workers
	if workerCount <= 0 {
		workerCount = historyWorkerCount
	}
	if workerCount > len(candidates) {
		workerCount = len(candidates)
	}
	for i := 0; i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for security := range jobs {
				candles, err := historyWithRetry(ctx, source, historyRequest{
					Security: security,
					Kind:     kind,
				}, count, true, timeout)
				// An empty series is an answer, not a failure: securities that
				// never traded (structured notes, far futures) are asked once a
				// day instead of being retried all day long.
				if err != nil {
					if ctx.Err() != nil {
						continue
					}
					log.Warnf("daily gethistorydata %s period %d: %v", security.Symbol(), kind.ID, err)
					mu.Lock()
					failed = append(failed, security)
					mu.Unlock()
					continue
				}
				rows, last := writeCompletedDailyCandles(security, candles, historyDateKey(now()), kind, write)
				mu.Lock()
				stats.ok++
				stats.rows += rows
				stats.last[security.Symbol()] = last
				mu.Unlock()
			}
		}()
	}
sendLoop:
	for _, security := range candidates {
		select {
		case jobs <- security:
		case <-ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	wg.Wait()
	return stats, failed
}

func historyWithRetry(
	ctx context.Context,
	source HistorySource,
	request historyRequest,
	count int,
	reset bool,
	timeout time.Duration,
) ([]Candle, error) {
	var lastErr error
	for attempt := 1; attempt <= historyRequestAttempts; attempt++ {
		requestCtx := ctx
		cancel := func() {}
		if timeout > 0 {
			requestCtx, cancel = context.WithTimeout(ctx, timeout)
		}
		candles, err := source.History(requestCtx, HistoryRequest{
			Symbol: request.Security.Symbol(),
			Period: request.Kind.ID,
			Count:  count,
			Reset:  reset,
		})
		cancel()
		if err == nil {
			return candles, nil
		}
		lastErr = err
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		if attempt == historyRequestAttempts {
			break
		}
		delay := historyRetryBase * time.Duration(1<<(attempt-1))
		if err := waitForContext(ctx, delay); err != nil {
			return nil, err
		}
	}
	return nil, lastErr
}

// runDailyHistoryLoop keeps the last completed daily candle of every candidate
// in ClickHouse: once per Moscow day it requests each candidate, retries
// failures with backoff, picks up candidates added later in the session and
// sleeps until the next Moscow day. A refresh trigger (SIGHUP) repeats the day.
func runDailyHistoryLoop(
	ctx context.Context,
	source HistorySource,
	candidates *dailyHistoryCandidates,
	kind CandleKind,
	count int,
	timeout time.Duration,
	now func() time.Time,
	trigger <-chan struct{},
	write func(secCode string, period int, items []Candle),
	workers int,
) {
	if count <= 0 {
		log.Warnf("Daily history disabled: count %d must be positive", count)
		return
	}
	day := ""
	var (
		done       map[Symbol]struct{}
		failures   map[Symbol]int
		stats      dailyHistoryStats
		gaveUp     int
		dirty      bool
		dayStarted time.Time
	)
	retryDelay := dailyHistoryRetryMin
	for ctx.Err() == nil {
		if runDay := historyDateKey(now()); runDay != day {
			if day != "" {
				log.Infof("Daily history: date changed %s -> %s", day, runDay)
			}
			day = runDay
			done = make(map[Symbol]struct{})
			failures = make(map[Symbol]int)
			stats = newDailyHistoryStats()
			gaveUp = 0
			dirty = false
			retryDelay = dailyHistoryRetryMin
		}
		// Drain before the snapshot: a candidate added after it wakes the wait.
		candidates.drainWake()
		all := candidates.snapshot()
		var pending []Security
		for _, security := range all {
			symbol := security.Symbol()
			if _, ok := done[symbol]; ok || failures[symbol] >= dailyHistoryMaxFailures {
				continue
			}
			pending = append(pending, security)
		}
		if len(pending) == 0 {
			if dirty {
				sum := stats.summary(day)
				log.Infof(
					"Daily history %s: candidates=%d ok=%d rows=%d latest=%s on_latest=%d "+
						"stale_7d=%d stale_30d=%d no_trades=%d gave_up=%d elapsed=%s period=%d",
					day, len(all), stats.ok, stats.rows, sum.latest, sum.onLatest,
					sum.stale7d, sum.stale30d, sum.noTrades, gaveUp, now().Sub(dayStarted).Round(time.Second), kind.ID,
				)
				dirty = false
			}
			var reason dailyHistoryWakeReason
			var err error
			if len(all) == 0 {
				reason, err = waitDailyHistory(ctx, dailyHistoryRetryMin, trigger, candidates.trigger())
			} else {
				reason, err = waitUntilNextMoscowDay(ctx, now(), trigger, candidates.trigger())
			}
			if err != nil {
				return
			}
			if reason == dailyHistoryWakeRefresh {
				log.Info("Daily history: full refresh requested")
				day = ""
			}
			continue
		}

		if !dirty {
			dayStarted = now()
		}
		batch, failed := fetchDailyHistory(ctx, source, pending, kind, count, timeout, workers, now, write)
		if ctx.Err() != nil {
			return
		}
		dirty = true
		stats.ok += batch.ok
		stats.rows += batch.rows
		for symbol, last := range batch.last {
			stats.last[symbol] = last
			done[symbol] = struct{}{}
		}
		if len(failed) == 0 {
			retryDelay = dailyHistoryRetryMin
			continue
		}
		for _, security := range failed {
			symbol := security.Symbol()
			failures[symbol]++
			if failures[symbol] >= dailyHistoryMaxFailures {
				log.Warnf("Daily history %s: %s failed %d times; giving up until next day", day, symbol, failures[symbol])
				gaveUp++
			}
		}
		log.Warnf("Daily history %s: %d of %d failed; retry in %s", day, len(failed), len(pending), retryDelay)
		reason, err := waitDailyHistory(ctx, retryDelay, trigger, candidates.trigger())
		if err != nil {
			return
		}
		if reason == dailyHistoryWakeRefresh {
			log.Info("Daily history: full refresh requested")
			day = ""
		}
		retryDelay = nextRetryDelay(retryDelay, dailyHistoryRetryMax)
	}
}

func waitUntilNextMoscowDay(
	ctx context.Context,
	now time.Time,
	refresh <-chan struct{},
	candidates <-chan struct{},
) (dailyHistoryWakeReason, error) {
	local := now.In(moscowLocation)
	next := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 5, 0, moscowLocation)
	return waitDailyHistory(ctx, next.Sub(now), refresh, candidates)
}
