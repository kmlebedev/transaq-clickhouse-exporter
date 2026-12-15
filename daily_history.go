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
)

var historyRetryBase = 500 * time.Millisecond

type dailyHistoryResponse struct {
	security Security
	candles  []Candle
}

var dailyHistoryTrigger = make(chan struct{}, 1)

func historyDateKey(value time.Time) string {
	return value.In(moscowLocation).Format("2006-01-02")
}

func triggerDailyHistory() {
	select {
	case dailyHistoryTrigger <- struct{}{}:
	default:
	}
}

func waitDailyHistory(ctx context.Context, delay time.Duration) error {
	if delay <= 0 {
		delay = 0
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-dailyHistoryTrigger:
		return nil
	case <-timer.C:
		return nil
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
) ([]dailyHistoryResponse, []Security) {
	responses := make([]dailyHistoryResponse, len(candidates))
	failed := make([]bool, len(candidates))
	jobs := make(chan int)
	var workers sync.WaitGroup
	workerCount := historyWorkerCount
	if workerCount > len(candidates) {
		workerCount = len(candidates)
	}
	for i := 0; i < workerCount; i++ {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for index := range jobs {
				security := candidates[index]
				candles, err := historyWithRetry(ctx, source, historyRequest{
					Security: security,
					Kind:     kind,
				}, count, true, timeout)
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
	workers.Wait()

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
		requestCtx, cancel := context.WithTimeout(ctx, timeout)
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
func selectDailyHistory(
	responses []dailyHistoryResponse,
	now time.Time,
	forcedDate string,
	kind CandleKind,
	write func(secCode string, period int, items []Candle),
) (targetDate string, loaded int, traded int) {
	today := historyDateKey(now)
	targetDate = forcedDate
	if targetDate == "" {
		for _, response := range responses {
			for _, candle := range response.candles {
				date := historyDateKey(candle.Time)
				if date < today && date > targetDate {
					targetDate = date
				}
			}
		}
	}
	if targetDate == "" {
		return "", 0, 0
	}
	for _, response := range responses {
		for _, candle := range response.candles {
			if historyDateKey(candle.Time) != targetDate || candle.Volume == 0 {
				continue
			}
			write(response.security.SecCode, kind.ID, []Candle{candle})
			loaded++
			traded++
			break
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
) (string, int, int, []Security, error) {
	if len(candidates) == 0 {
		return forcedDate, 0, 0, nil, nil
	}
	if count <= 0 {
		return forcedDate, 0, 0, nil, errors.New("daily history count must be positive")
	}
	responses, failed := fetchDailyHistory(ctx, source, candidates, kind, count, timeout)
	target, loaded, traded := selectDailyHistory(responses, now, forcedDate, kind, write)
	return target, loaded, traded, failed, ctx.Err()
}

func runDailyHistoryLoop(
	ctx context.Context,
	source HistorySource,
	candidates []Security,
	kind CandleKind,
	count int,
	timeout time.Duration,
	now func() time.Time,
	write func(secCode string, period int, items []Candle),
) {
	pending := append([]Security(nil), candidates...)
	targetDate := ""
	retryDelay := dailyHistoryRetryMin
	for {
		current := now()
		runDate := historyDateKey(current)
		target, loaded, traded, failed, err := dailyHistoryBatch(
			ctx, source, pending, kind, count, timeout, current, targetDate, write,
		)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			log.Warnf("daily history batch: %v; retry in %s", err, retryDelay)
		} else {
			if target != "" {
				targetDate = target
			}
			if len(failed) == 0 && targetDate != "" {
				log.Infof(
					"Daily history %s: candidates=%d loaded=%d traded=%d period=%d",
					targetDate, len(pending), loaded, traded, kind.Period,
				)
				pending = append([]Security(nil), candidates...)
				targetDate = ""
				retryDelay = dailyHistoryRetryMin
				if historyDateKey(now()) != runDate {
					continue
				}
				if waitUntilNextMoscowDay(ctx, now()) != nil {
					return
				}
				continue
			}
			if len(failed) == 0 {
				log.Warnf("Daily history: no completed trading date in %d responses; retry in %s", len(pending), retryDelay)
				pending = append([]Security(nil), candidates...)
				targetDate = ""
			} else {
				log.Warnf(
					"Daily history %s: loaded=%d, %d candidates failed; retry in %s",
					targetDate, loaded, len(failed), retryDelay,
				)
				pending = failed
			}
		}
		if waitDailyHistory(ctx, retryDelay) != nil {
			return
		}
		if retryDelay < dailyHistoryRetryMax/2 {
			retryDelay *= 2
		} else {
			retryDelay = dailyHistoryRetryMax
		}
	}
}

func waitUntilNextMoscowDay(ctx context.Context, now time.Time) error {
	local := now.In(moscowLocation)
	next := time.Date(local.Year(), local.Month(), local.Day()+1, 0, 0, 5, 0, moscowLocation)
	return waitDailyHistory(ctx, time.Until(next))
}
