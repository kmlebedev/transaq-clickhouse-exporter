package main

import (
	"context"
	"errors"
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
	dailyHistoryMaxAgeDays   = 30
)

var (
	historyRetryBase         = 500 * time.Millisecond
	dailyHistoryBatchTimeout = 10 * time.Minute
	dailyHistoryMaxFailures  = 5
)

type dailyHistoryResponse struct {
	security Security
	candles  []Candle
}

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

// fetchDailyHistory requests the latest daily series for every candidate. A
// call returns failed candidates separately so the next cycle can retry only
// them, without issuing the whole batch again.
func fetchDailyHistory(
	ctx context.Context,
	source HistorySource,
	candidates []Security,
	kind CandleKind,
	count int,
	timeout time.Duration,
	workers int,
) ([]dailyHistoryResponse, []Security) {
	responses := make([]dailyHistoryResponse, len(candidates))
	failed := make([]bool, len(candidates))
	jobs := make(chan int)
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
			for index := range jobs {
				security := candidates[index]
				candles, err := historyWithRetry(ctx, source, historyRequest{
					Security: security,
					Kind:     kind,
				}, count, true, timeout)
				if err == nil && len(candles) == 0 {
					err = errors.New("empty history response")
				}
				if err != nil {
					if ctx.Err() == nil {
						log.Warnf("daily gethistorydata %s period %d: %v", security.Symbol(), kind.ID, err)
					}
					failed[index] = true
					continue
				}
				responses[index] = dailyHistoryResponse{security: security, candles: candles}
			}
		}()
	}
sendLoop:
	for index := range candidates {
		select {
		case jobs <- index:
		case <-ctx.Done():
			break sendLoop
		}
	}
	close(jobs)
	wg.Wait()

	succeeded := make([]dailyHistoryResponse, 0, len(candidates))
	var retry []Security
	for index, security := range candidates {
		if ctx.Err() != nil {
			return succeeded, candidates[index:]
		}
		if failed[index] {
			retry = append(retry, security)
			continue
		}
		succeeded = append(succeeded, responses[index])
	}
	return succeeded, retry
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

// selectDailyHistory derives the last completed Moscow trading date from the
// native series and returns only target-date candles with actual trades. When
// forcedDate is set, retries reuse the date already established by the batch.
// loaded counts securities with a target-date candle; traded counts securities
// written to ClickHouse (positive volume).
func selectDailyHistory(
	responses []dailyHistoryResponse,
	now time.Time,
	forcedDate string,
	kind CandleKind,
	write func(secCode string, period int, items []Candle),
) (targetDate string, loaded int, traded int) {
	today := historyDateKey(now)
	oldest := historyDateKey(now.AddDate(0, 0, -dailyHistoryMaxAgeDays))
	targetDate = forcedDate
	if targetDate != "" && (targetDate >= today || targetDate < oldest) {
		targetDate = ""
	}
	if targetDate == "" {
		for _, response := range responses {
			for _, candle := range response.candles {
				if !validCandleTime(candle.Time) {
					continue
				}
				date := historyDateKey(candle.Time)
				if date < today && date >= oldest && date > targetDate {
					targetDate = date
				}
			}
		}
	}
	if targetDate == "" {
		return "", 0, 0
	}
	for _, response := range responses {
		hasTargetDate := false
		wrote := false
		for _, candle := range response.candles {
			if !validCandleTime(candle.Time) || historyDateKey(candle.Time) != targetDate {
				continue
			}
			hasTargetDate = true
			if wrote || candle.Volume == 0 {
				continue
			}
			write(response.security.SecCode, kind.ID, []Candle{candle})
			wrote = true
			traded++
		}
		if hasTargetDate {
			loaded++
		}
	}
	return targetDate, loaded, traded
}

func dailyHistoryBatch(
	ctx context.Context,
	source HistorySource,
	candidates []Security,
	kind CandleKind,
	count int,
	timeout time.Duration,
	now time.Time,
	forcedDate string,
	write func(secCode string, period int, items []Candle),
	workers int,
) (string, int, int, []Security, error) {
	if len(candidates) == 0 {
		return forcedDate, 0, 0, nil, nil
	}
	if count <= 0 {
		return forcedDate, 0, 0, nil, errors.New("daily history count must be positive")
	}
	batchCtx, cancel := context.WithTimeout(ctx, dailyHistoryBatchTimeout)
	defer cancel()
	responses, failed := fetchDailyHistory(batchCtx, source, candidates, kind, count, timeout, workers)
	if err := batchCtx.Err(); err != nil {
		if ctx.Err() != nil {
			err = ctx.Err()
		}
		return forcedDate, 0, 0, failed, err
	}
	target, loaded, traded := selectDailyHistory(responses, now, forcedDate, kind, write)
	return target, loaded, traded, failed, nil
}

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
	var pending []Security
	known := make(map[Symbol]struct{})
	failures := make(map[Symbol]int)
	targetDate := ""
	targetDay := ""
	dayLoaded := 0
	dayTraded := 0
	dayGaveUp := 0
	retryDelay := dailyHistoryRetryMin
	forceRefresh := false
	resetCandidates := func() {
		pending = nil
		known = make(map[Symbol]struct{})
	}
	resetDay := func() {
		resetCandidates()
		failures = make(map[Symbol]int)
		targetDate = ""
		targetDay = ""
		dayLoaded = 0
		dayTraded = 0
		dayGaveUp = 0
	}
	for {
		if ctx.Err() != nil {
			return
		}
		if forceRefresh {
			log.Info("Daily history: full refresh requested")
			resetDay()
			retryDelay = dailyHistoryRetryMin
			forceRefresh = false
		}
		current := now()
		runDate := historyDateKey(current)
		if targetDate != "" && targetDay != runDate {
			log.Infof("Daily history: date changed %s -> %s, dropping forced %s", targetDay, runDate, targetDate)
			resetDay()
			retryDelay = dailyHistoryRetryMin
		}
		all := candidates.snapshot()
		if len(all) == 0 {
			reason, err := waitDailyHistory(ctx, dailyHistoryRetryMin, trigger, candidates.trigger())
			if err != nil {
				return
			}
			if reason == dailyHistoryWakeRefresh {
				forceRefresh = true
			}
			continue
		}
		for _, security := range all {
			symbol := security.Symbol()
			if _, exists := known[symbol]; exists {
				continue
			}
			known[symbol] = struct{}{}
			pending = append(pending, security)
		}
		totalCandidates := len(known)
		if len(pending) == 0 {
			reason, err := waitDailyHistory(ctx, dailyHistoryRetryMin, trigger, candidates.trigger())
			if err != nil {
				return
			}
			if reason == dailyHistoryWakeRefresh {
				forceRefresh = true
			}
			continue
		}
		target, loaded, traded, failed, err := dailyHistoryBatch(
			ctx, source, pending, kind, count, timeout, current, targetDate, write, workers,
		)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warnf("daily history batch: %v; retry in %s", err, retryDelay)
		} else {
			if target != "" {
				if targetDate != target {
					dayLoaded, dayTraded = 0, 0
					failures = make(map[Symbol]int)
					dayGaveUp = 0
				}
				targetDate = target
				targetDay = runDate
				dayLoaded += loaded
				dayTraded += traded
			}
			stillRetry := make([]Security, 0, len(failed))
			for _, security := range failed {
				symbol := security.Symbol()
				failures[symbol]++
				if failures[symbol] >= dailyHistoryMaxFailures {
					log.Warnf(
						"Daily history %s: %s failed %d times; giving up until next day",
						targetDate, symbol, failures[symbol],
					)
					dayGaveUp++
					continue
				}
				stillRetry = append(stillRetry, security)
			}
			if len(stillRetry) == 0 && targetDate != "" {
				log.Infof(
					"Daily history %s: candidates=%d loaded=%d traded=%d failed=%d period=%d",
					targetDate, totalCandidates, dayLoaded, dayTraded, dayGaveUp, kind.ID,
				)
				pending = nil
				retryDelay = dailyHistoryRetryMin
				if historyDateKey(now()) != runDate {
					continue
				}
				candidates.drainWake()
				hasNew := false
				for _, security := range candidates.snapshot() {
					if _, exists := known[security.Symbol()]; !exists {
						hasNew = true
						break
					}
				}
				if hasNew {
					continue
				}
				reason, waitErr := waitUntilNextMoscowDay(ctx, now(), trigger, candidates.trigger())
				if waitErr != nil {
					return
				}
				if reason == dailyHistoryWakeRefresh {
					forceRefresh = true
				}
				continue
			}
			if targetDate == "" {
				log.Warnf("Daily history: no completed trading date in %d responses; retry in %s", totalCandidates, retryDelay)
				resetDay()
			} else {
				log.Warnf(
					"Daily history %s: candidates=%d loaded=%d traded=%d, %d failed; retry in %s",
					targetDate, totalCandidates, dayLoaded, dayTraded, len(stillRetry), retryDelay,
				)
				pending = append([]Security(nil), stillRetry...)
			}
		}
		reason, err := waitDailyHistory(ctx, retryDelay, trigger, candidates.trigger())
		if err != nil {
			return
		}
		if reason == dailyHistoryWakeRefresh {
			forceRefresh = true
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
