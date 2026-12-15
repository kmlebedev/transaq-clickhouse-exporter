package main

import (
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	EnvOrderbookBatchSize        = "EXPORT_ORDERBOOK_BATCH_SIZE"
	EnvOrderbookFlushMS          = "EXPORT_ORDERBOOK_FLUSH_MS"
	EnvOrderbookSnapshotMS       = "EXPORT_ORDERBOOK_SNAPSHOT_MS"
	EnvOrderbookInvalidThreshold = "EXPORT_ORDERBOOK_INVALID_THRESHOLD"
	EnvOrderbookInvalidWindowMS  = "EXPORT_ORDERBOOK_INVALID_WINDOW_MS"

	defaultOrderbookBatchSize        = 1000
	defaultOrderbookFlushMS          = 500
	defaultOrderbookSnapshotMS       = 1000
	defaultOrderbookInvalidThreshold = 5
	defaultOrderbookInvalidWindowMS  = 60000

	orderbookInsertTimeout = 10 * time.Second
	orderbookCloseTimeout  = 5 * time.Second
)

var (
	errOrderbookWriterClosed       = errors.New("orderbook writer is closed")
	errOrderbookInsertFailed       = errors.New("orderbook insert failed")
	errOrderbookResnapshotRequired = errors.New("orderbook resnapshot required: supervised reconnect")
	errOrderbookResnapshotStorm    = errors.New("orderbook resnapshot storm")
)

type orderbookSettings struct {
	BatchSize     int
	FlushEvery    time.Duration
	SnapshotEvery time.Duration
}

func orderbookPositiveEnvInt(name string, fallback int) int {
	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value <= 0 {
		log.Warnf("%s=%q is invalid; using default %d", name, raw, fallback)
		return fallback
	}
	return value
}

func orderbookSettingsFromEnv() orderbookSettings {
	return orderbookSettings{
		BatchSize:     orderbookPositiveEnvInt(EnvOrderbookBatchSize, defaultOrderbookBatchSize),
		FlushEvery:    time.Duration(orderbookPositiveEnvInt(EnvOrderbookFlushMS, defaultOrderbookFlushMS)) * time.Millisecond,
		SnapshotEvery: time.Duration(orderbookPositiveEnvInt(EnvOrderbookSnapshotMS, defaultOrderbookSnapshotMS)) * time.Millisecond,
	}
}

type orderbookStormConfig struct {
	Threshold int
	Window    time.Duration
}

func orderbookStormSettingsFromEnv() orderbookStormConfig {
	return orderbookStormConfig{
		Threshold: orderbookPositiveEnvInt(EnvOrderbookInvalidThreshold, defaultOrderbookInvalidThreshold),
		Window:    time.Duration(orderbookPositiveEnvInt(EnvOrderbookInvalidWindowMS, defaultOrderbookInvalidWindowMS)) * time.Millisecond,
	}
}

var stormGlobalSymbol = Symbol{Board: "*", SecCode: "*"}

type orderbookStormError struct {
	Key    Symbol
	Count  int
	Window time.Duration
	Detail string
}

func (e *orderbookStormError) Error() string {
	return fmt.Sprintf("%s: key=%s:%s count=%d window=%s detail=%s",
		errOrderbookResnapshotStorm, e.Key.Board, e.Key.SecCode, e.Count, e.Window, e.Detail)
}

func (e *orderbookStormError) Unwrap() error { return errOrderbookResnapshotStorm }

// orderbookStormBreaker counts invalidations in a deterministic sliding
// window per symbol (and a global key for session-status storms). A successful
// snapshot intentionally does not clear the window so an alternating
// snapshot/invalid storm cannot mask itself; decay happens only by window
// expiry. Once tripped it stays tripped so the supervisor can stop a reconnect
// storm instead of continuing automatically.
type orderbookStormBreaker struct {
	mu        sync.Mutex
	threshold int
	window    time.Duration
	events    map[Symbol][]time.Time
	tripped   *orderbookStormError
}

func newOrderbookStormBreaker(cfg orderbookStormConfig) *orderbookStormBreaker {
	if cfg.Threshold <= 0 {
		cfg.Threshold = defaultOrderbookInvalidThreshold
	}
	if cfg.Window <= 0 {
		cfg.Window = defaultOrderbookInvalidWindowMS * time.Millisecond
	}
	return &orderbookStormBreaker{
		threshold: cfg.Threshold,
		window:    cfg.Window,
		events:    make(map[Symbol][]time.Time),
	}
}

func (b *orderbookStormBreaker) record(symbol Symbol, at time.Time, detail string) error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.tripped != nil {
		return b.tripped
	}
	if at.IsZero() {
		at = time.Now().UTC()
	}
	cutoff := at.Add(-b.window)
	existing := b.events[symbol]
	kept := existing[:0]
	for _, eventAt := range existing {
		if eventAt.After(cutoff) {
			kept = append(kept, eventAt)
		}
	}
	kept = append(kept, at)
	b.events[symbol] = kept
	if len(kept) >= b.threshold {
		b.tripped = &orderbookStormError{
			Key: symbol, Count: len(kept), Window: b.window, Detail: detail,
		}
		return b.tripped
	}
	return nil
}

func (b *orderbookStormBreaker) recordAll(symbols []Symbol, at time.Time, detail string) error {
	if b == nil {
		return nil
	}
	seen := make(map[Symbol]struct{}, len(symbols))
	var stormErr error
	for _, symbol := range symbols {
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		if err := b.record(symbol, at, detail); err != nil && stormErr == nil {
			stormErr = err
		}
	}
	return stormErr
}

type orderbookWriterOptions struct {
	BatchSize        int
	FlushEvery       time.Duration
	SnapshotEvery    time.Duration
	InsertTimeout    time.Duration
	CloseTimeout     time.Duration
	OrderbookEnabled bool
	OnFatal          func(error)
	Now              func() time.Time
	Breaker          *orderbookStormBreaker
}

type orderbookQueueKind uint8

const (
	orderbookQueueQuotes orderbookQueueKind = iota + 1
	orderbookQueueStatus
	orderbookQueueSessionFailed
)

type orderbookQueueItem struct {
	kind   orderbookQueueKind
	quotes QuotesEvent
	status StatusEvent
	reason string
}

type bookKey struct {
	SessionID string
	Board     string
	SecCode   string
}

type orderbookEventMeta struct {
	SessionID  string
	Seq        uint64
	ObservedAt time.Time
	RecvTS     time.Time
	SecID      int
	Board      string
	SecCode    string
}

func normalizeOrderbookMeta(sessionID string, seq uint64, observed, recv time.Time, secID int, board, secCode string, now time.Time) orderbookEventMeta {
	if observed.IsZero() {
		observed = now
	}
	if recv.IsZero() {
		recv = observed
	}
	return orderbookEventMeta{
		SessionID:  sessionID,
		Seq:        seq,
		ObservedAt: observed.UTC().Truncate(time.Millisecond),
		RecvTS:     recv.UTC().Truncate(time.Microsecond),
		SecID:      secID,
		Board:      board,
		SecCode:    secCode,
	}
}

type orderbookBook struct {
	key            bookKey
	secID          int
	synced         bool
	book           orderbook
	dirty          bool
	lastSnapshotAt time.Time
	lastMeta       orderbookEventMeta
}

type orderbookWriter struct {
	opts          orderbookWriterOptions
	baseCtx       context.Context
	cancel        context.CancelFunc
	mu            sync.Mutex
	queue         []orderbookQueueItem
	nextQueueWarn int
	wake          chan struct{}
	stop          chan struct{}
	done          chan struct{}
	closeOnce     sync.Once
	stopped       bool
	err           error
	fatal         bool

	seenQuotes   bool
	books        map[bookKey]*orderbookBook
	lastSeq      map[string]uint64
	eventRows    []orderbookEventRow
	snapshotRows []orderbookSnapshotRow
}

func newOrderbookWriter(opts orderbookWriterOptions) *orderbookWriter {
	if opts.BatchSize <= 0 || opts.FlushEvery <= 0 || opts.SnapshotEvery <= 0 {
		settings := orderbookSettingsFromEnv()
		if opts.BatchSize <= 0 {
			opts.BatchSize = settings.BatchSize
		}
		if opts.FlushEvery <= 0 {
			opts.FlushEvery = settings.FlushEvery
		}
		if opts.SnapshotEvery <= 0 {
			opts.SnapshotEvery = settings.SnapshotEvery
		}
	}
	if opts.InsertTimeout <= 0 {
		opts.InsertTimeout = orderbookInsertTimeout
	}
	if opts.CloseTimeout <= 0 {
		opts.CloseTimeout = orderbookCloseTimeout
	}
	if opts.Now == nil {
		opts.Now = func() time.Time { return time.Now().UTC() }
	}
	if opts.Breaker == nil {
		opts.Breaker = newOrderbookStormBreaker(orderbookStormSettingsFromEnv())
	}
	ctx, cancel := context.WithCancel(context.Background())
	writer := &orderbookWriter{
		opts:          opts,
		baseCtx:       ctx,
		cancel:        cancel,
		nextQueueWarn: eventQueueWarningSize,
		wake:          make(chan struct{}, 1),
		stop:          make(chan struct{}),
		done:          make(chan struct{}),
		books:         make(map[bookKey]*orderbookBook),
		lastSeq:       make(map[string]uint64),
	}
	go writer.run()
	return writer
}

func (w *orderbookWriter) now() time.Time {
	return w.opts.Now().UTC()
}

func (w *orderbookWriter) activeForOrderbook() bool {
	return w.opts.OrderbookEnabled || w.seenQuotes || len(w.books) > 0
}

func (w *orderbookWriter) recordInvalid(keys []Symbol, at time.Time, detail string) error {
	if w.opts.Breaker == nil || len(keys) == 0 {
		return nil
	}
	return w.opts.Breaker.recordAll(keys, at, detail)
}

func (w *orderbookWriter) Push(event Event) error {
	var item orderbookQueueItem
	switch event := event.(type) {
	case QuotesEvent:
		item = orderbookQueueItem{kind: orderbookQueueQuotes, quotes: event}
	case StatusEvent:
		item = orderbookQueueItem{kind: orderbookQueueStatus, status: event}
	default:
		return nil
	}
	w.mu.Lock()
	if w.err != nil {
		err := w.err
		w.mu.Unlock()
		return err
	}
	if w.stopped {
		w.mu.Unlock()
		return errOrderbookWriterClosed
	}
	w.queue = append(w.queue, item)
	if len(w.queue) >= w.nextQueueWarn {
		log.Warnf("TRANSAQ orderbook queue reached %d events", len(w.queue))
		w.nextQueueWarn *= 2
	}
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
	return nil
}

func (w *orderbookWriter) SessionFailed(reason string) {
	w.mu.Lock()
	if w.err != nil || w.stopped {
		w.mu.Unlock()
		return
	}
	w.queue = append(w.queue, orderbookQueueItem{kind: orderbookQueueSessionFailed, reason: reason})
	w.mu.Unlock()
	select {
	case w.wake <- struct{}{}:
	default:
	}
}

func (w *orderbookWriter) Err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.err
}

func (w *orderbookWriter) setFatal(err error) {
	if err == nil {
		return
	}
	w.mu.Lock()
	first := !w.fatal
	if first {
		w.fatal = true
		w.err = err
	}
	w.mu.Unlock()
	if first {
		log.Errorf("TRANSAQ orderbook writer: %v", err)
		if w.opts.OnFatal != nil {
			w.opts.OnFatal(err)
		}
	}
}

func (w *orderbookWriter) Close() error {
	w.closeOnce.Do(func() {
		w.mu.Lock()
		w.stopped = true
		w.mu.Unlock()
		close(w.stop)
	})
	timer := time.NewTimer(w.opts.CloseTimeout)
	defer timer.Stop()
	select {
	case <-w.done:
		err := w.Err()
		w.cancel()
		return err
	case <-timer.C:
		timeoutErr := fmt.Errorf("orderbook writer close timeout after %s", w.opts.CloseTimeout)
		w.setFatal(timeoutErr)
		w.cancel()
		grace := time.NewTimer(100 * time.Millisecond)
		defer grace.Stop()
		select {
		case <-w.done:
		case <-grace.C:
		}
		if err := w.Err(); err != nil {
			return err
		}
		return timeoutErr
	}
}

func (w *orderbookWriter) run() {
	defer close(w.done)
	flushTicker := time.NewTicker(w.opts.FlushEvery)
	defer flushTicker.Stop()

	var trailingTimer *time.Timer
	var trailingC <-chan time.Time
	defer func() {
		if trailingTimer != nil {
			trailingTimer.Stop()
		}
	}()
	resetTrailing := func() {
		delay, ok := w.nextTrailingDelay(w.now())
		if !ok {
			if trailingTimer != nil && !trailingTimer.Stop() {
				select {
				case <-trailingTimer.C:
				default:
				}
			}
			trailingC = nil
			return
		}
		if trailingTimer == nil {
			trailingTimer = time.NewTimer(delay)
		} else {
			if !trailingTimer.Stop() {
				select {
				case <-trailingTimer.C:
				default:
				}
			}
			trailingTimer.Reset(delay)
		}
		trailingC = trailingTimer.C
	}

	for {
		select {
		case <-w.wake:
			if w.drainQueue() {
				return
			}
			resetTrailing()
		case <-w.stop:
			w.drainQueue()
			if w.isFatal() {
				return
			}
			if err := w.forceTrailingSnapshots(w.now()); err != nil {
				w.handleFatal(err)
				return
			}
			if err := w.flushBuffered(true); err != nil {
				w.handleFatal(err)
				return
			}
			return
		case <-flushTicker.C:
			if w.isFatal() {
				return
			}
			if err := w.flushBuffered(true); err != nil {
				w.handleFatal(err)
				return
			}
		case <-trailingC:
			if w.isFatal() {
				return
			}
			if err := w.emitDueSnapshots(w.now()); err != nil {
				w.handleFatal(err)
				return
			}
			resetTrailing()
		}
	}
}

func (w *orderbookWriter) isFatal() bool {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.fatal
}

func (w *orderbookWriter) handleFatal(err error) {
	if err == nil {
		return
	}
	w.setFatal(err)
	if errors.Is(err, errOrderbookInsertFailed) && w.baseCtx.Err() == nil {
		w.attemptGapsOnInsertFailure()
	}
	w.cancel()
}

func (w *orderbookWriter) drainQueue() bool {
	for {
		w.mu.Lock()
		items := w.queue
		w.queue = nil
		w.mu.Unlock()
		if len(items) == 0 {
			return w.isFatal()
		}
		for _, item := range items {
			if w.isFatal() {
				return true
			}
			if err := w.processItem(item); err != nil {
				w.handleFatal(err)
				return true
			}
		}
	}
}

func (w *orderbookWriter) processItem(item orderbookQueueItem) error {
	switch item.kind {
	case orderbookQueueQuotes:
		return w.processQuotes(item.quotes)
	case orderbookQueueStatus:
		return w.processStatus(item.status, w.now())
	case orderbookQueueSessionFailed:
		now := w.now()
		if !w.activeForOrderbook() {
			return nil
		}
		reason := item.reason
		if reason == "" {
			reason = OrderbookReasonSessionError
		}
		meta := normalizeOrderbookMeta("", 0, now, now, 0, "", "", now)
		return w.failSessionStatus("", meta, reason, now)
	default:
		return nil
	}
}

func (w *orderbookWriter) sortedBookKeys() []bookKey {
	keys := make([]bookKey, 0, len(w.books))
	for key := range w.books {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].Board != keys[j].Board {
			return keys[i].Board < keys[j].Board
		}
		if keys[i].SecCode != keys[j].SecCode {
			return keys[i].SecCode < keys[j].SecCode
		}
		return keys[i].SessionID < keys[j].SessionID
	})
	return keys
}

func (w *orderbookWriter) processStatus(event StatusEvent, now time.Time) error {
	if !w.activeForOrderbook() {
		return nil
	}
	meta := normalizeOrderbookMeta(event.SessionID, 0, event.ObservedAt, event.RecvTS, 0, "", "", now)
	switch {
	case event.Recover:
		return w.failSessionStatus(event.SessionID, meta, OrderbookReasonRecover, now)
	case event.Err != "" || !event.Connected:
		return w.failSessionStatus(event.SessionID, meta, OrderbookReasonSessionError, now)
	default:
		return nil
	}
}

func (w *orderbookWriter) failSessionStatus(sessionID string, meta orderbookEventMeta, reason string, now time.Time) error {
	if reason == "" {
		reason = OrderbookReasonSessionError
	}
	var targets []*orderbookBook
	for _, key := range w.sortedBookKeys() {
		if sessionID != "" && key.SessionID != sessionID {
			continue
		}
		book := w.books[key]
		if book == nil || !book.synced {
			continue
		}
		targets = append(targets, book)
	}
	// Pure connectivity statuses/session failures without any built L2 book
	// still escalate the supervised reconnect, but never count toward the
	// resnapshot storm breaker.
	var stormErr error
	if len(targets) > 0 {
		keys := make([]Symbol, 0, len(targets)+1)
		keys = append(keys, stormGlobalSymbol)
		for _, book := range targets {
			keys = append(keys, Symbol{Board: book.key.Board, SecCode: book.key.SecCode})
		}
		stormErr = w.recordInvalid(keys, meta.ObservedAt, reason)
	}
	gapReason := reason
	if stormErr != nil {
		gapReason = OrderbookReasonResnapshotStorm
	}
	for _, book := range targets {
		if book.dirty {
			if err := w.emitBookSnapshot(book, now); err != nil {
				return err
			}
		}
	}
	for _, book := range targets {
		seq := w.lastSeq[book.key.SessionID] + 1
		if err := w.appendGapRow(book, meta, seq, gapReason, now); err != nil {
			return err
		}
	}
	for _, key := range w.sortedBookKeys() {
		if sessionID == "" || key.SessionID == sessionID {
			delete(w.books, key)
		}
	}
	if err := w.flushBuffered(true); err != nil {
		return err
	}
	if stormErr != nil {
		return stormErr
	}
	return fmt.Errorf("%w: %s", errOrderbookResnapshotRequired, reason)
}

func (w *orderbookWriter) hasOtherSessionBooks(currentSession string) bool {
	for key := range w.books {
		if key.SessionID != currentSession {
			return true
		}
	}
	return false
}

func (w *orderbookWriter) failSessionChange(event QuotesEvent, meta orderbookEventMeta, now time.Time) error {
	eventSymbol := Symbol{Board: event.Board, SecCode: event.SecCode}
	var targets []*orderbookBook
	keys := []Symbol{stormGlobalSymbol, eventSymbol}
	for _, key := range w.sortedBookKeys() {
		if key.SessionID == event.SessionID {
			continue
		}
		book := w.books[key]
		if book != nil && book.synced {
			targets = append(targets, book)
			keys = append(keys, Symbol{Board: key.Board, SecCode: key.SecCode})
		}
	}
	stormErr := w.recordInvalid(keys, meta.ObservedAt, OrderbookReasonSessionChanged)
	gapReason := OrderbookReasonSessionChanged
	if stormErr != nil {
		gapReason = OrderbookReasonResnapshotStorm
	}
	for _, book := range targets {
		if book.dirty {
			if err := w.emitBookSnapshot(book, now); err != nil {
				return err
			}
		}
	}
	rawRows := rawRejectedEventRows(meta, orderbookKindSnapshot, OrderbookReasonSessionChanged, event.Levels)
	if err := w.appendEventRows(rawRows); err != nil {
		return err
	}
	for _, book := range targets {
		seq := w.lastSeq[book.key.SessionID] + 1
		if err := w.appendGapRow(book, meta, seq, gapReason, now); err != nil {
			return err
		}
	}
	for _, key := range w.sortedBookKeys() {
		if key.SessionID != event.SessionID {
			delete(w.books, key)
		}
	}
	if err := w.flushBuffered(true); err != nil {
		return err
	}
	if stormErr != nil {
		return stormErr
	}
	return fmt.Errorf("%w: %s", errOrderbookResnapshotRequired, OrderbookReasonSessionChanged)
}

func (w *orderbookWriter) processQuotes(event QuotesEvent) error {
	if event.SessionID == "" || event.Board == "" || event.SecCode == "" {
		log.Warnf("TRANSAQ orderbook: quotes event with empty identity dropped (session=%q board=%q sec_code=%q)",
			event.SessionID, event.Board, event.SecCode)
		return nil
	}
	now := w.now()
	meta := normalizeOrderbookMeta(event.SessionID, event.Seq, event.ObservedAt, event.RecvTS,
		event.SecID, event.Board, event.SecCode, now)
	w.seenQuotes = true
	if w.hasOtherSessionBooks(event.SessionID) {
		return w.failSessionChange(event, meta, now)
	}

	key := bookKey{SessionID: event.SessionID, Board: event.Board, SecCode: event.SecCode}
	last := w.lastSeq[event.SessionID]
	expected := last + 1
	if event.Seq != expected {
		log.Warnf("TRANSAQ orderbook: sequence gap on session %s board=%s sec_code=%s: expected %d got %d",
			event.SessionID, event.Board, event.SecCode, expected, event.Seq)
		return w.failSeqGap(event, meta, expected, now)
	}
	w.lastSeq[event.SessionID] = event.Seq

	book := w.books[key]
	if book == nil {
		book = &orderbookBook{
			key:      key,
			secID:    event.SecID,
			book:     newOrderbook(),
			lastMeta: meta,
		}
		w.books[key] = book
	}
	if !book.synced {
		next := newOrderbook()
		if err := next.applySnapshot(event.Levels); err != nil {
			return w.failBook(book, meta, orderbookKindSnapshot, orderbookInvalidReason(err), event.Levels, now)
		}
		book.book = next
		book.synced = true
		book.secID = event.SecID
		book.lastMeta = meta
		book.dirty = false
		rawRows, err := rawEventRows(meta, orderbookKindSnapshot, event.Levels)
		if err != nil {
			return w.failBook(book, meta, orderbookKindSnapshot, orderbookInvalidReason(err), event.Levels, now)
		}
		if err := w.appendEventRows(rawRows); err != nil {
			return err
		}
		book.lastSnapshotAt = now
		return w.appendBookSnapshot(book, now)
	}

	if err := book.book.applyDelta(event.Levels); err != nil {
		return w.failBook(book, meta, orderbookKindDelta, orderbookInvalidReason(err), event.Levels, now)
	}
	rawRows, err := rawEventRows(meta, orderbookKindDelta, event.Levels)
	if err != nil {
		return w.failBook(book, meta, orderbookKindDelta, orderbookInvalidReason(err), event.Levels, now)
	}
	book.secID = event.SecID
	book.lastMeta = meta
	book.dirty = true
	if err := w.appendEventRows(rawRows); err != nil {
		return err
	}
	if now.Sub(book.lastSnapshotAt) >= w.opts.SnapshotEvery {
		return w.emitBookSnapshot(book, now)
	}
	return nil
}

func (w *orderbookWriter) failBook(book *orderbookBook, meta orderbookEventMeta, kind, cause string, levels []QuoteLevel, now time.Time) error {
	symbol := Symbol{Board: book.key.Board, SecCode: book.key.SecCode}
	keys := []Symbol{stormGlobalSymbol, symbol}
	stormErr := w.recordInvalid(keys, meta.ObservedAt, cause)
	gapReason := cause
	if stormErr != nil {
		gapReason = OrderbookReasonResnapshotStorm
	}
	if book.dirty {
		if err := w.emitBookSnapshot(book, now); err != nil {
			return err
		}
	}
	if err := w.appendEventRows(rawRejectedEventRows(meta, kind, cause, levels)); err != nil {
		return err
	}
	if err := w.appendGapRow(book, meta, meta.Seq, gapReason, now); err != nil {
		return err
	}
	delete(w.books, book.key)
	if err := w.flushBuffered(true); err != nil {
		return err
	}
	if stormErr != nil {
		return stormErr
	}
	return fmt.Errorf("%w: %s", errOrderbookResnapshotRequired, cause)
}

func (w *orderbookWriter) failSeqGap(event QuotesEvent, meta orderbookEventMeta, expected uint64, now time.Time) error {
	reason := fmt.Sprintf("seq_gap:expected=%d:got=%d", expected, event.Seq)
	eventSymbol := Symbol{Board: event.Board, SecCode: event.SecCode}
	keys := []Symbol{stormGlobalSymbol, eventSymbol}
	var targets []*orderbookBook
	for _, key := range w.sortedBookKeys() {
		if key.SessionID != event.SessionID {
			continue
		}
		book := w.books[key]
		if book == nil || !book.synced {
			continue
		}
		targets = append(targets, book)
		keys = append(keys, Symbol{Board: key.Board, SecCode: key.SecCode})
	}
	stormErr := w.recordInvalid(keys, meta.ObservedAt, reason)
	gapReason := reason
	if stormErr != nil {
		gapReason = OrderbookReasonResnapshotStorm
	}

	eventKind := orderbookKindSnapshot
	eventKey := bookKey{SessionID: event.SessionID, Board: event.Board, SecCode: event.SecCode}
	if current := w.books[eventKey]; current != nil && current.synced {
		eventKind = orderbookKindDelta
	}
	for _, book := range targets {
		if book.dirty {
			if err := w.emitBookSnapshot(book, now); err != nil {
				return err
			}
		}
	}
	if err := w.appendEventRows(rawRejectedEventRows(meta, eventKind, OrderbookReasonDiscardedSeqGap, event.Levels)); err != nil {
		return err
	}
	emitted := make(map[Symbol]struct{}, len(targets))
	for _, book := range targets {
		if err := w.appendGapRow(book, meta, expected, gapReason, now); err != nil {
			return err
		}
		emitted[Symbol{Board: book.key.Board, SecCode: book.key.SecCode}] = struct{}{}
	}
	if _, ok := emitted[eventSymbol]; !ok {
		ephemeral := &orderbookBook{
			key:      eventKey,
			secID:    event.SecID,
			lastMeta: meta,
		}
		if err := w.appendGapRow(ephemeral, meta, expected, gapReason, now); err != nil {
			return err
		}
	}
	for _, key := range w.sortedBookKeys() {
		if key.SessionID == event.SessionID {
			delete(w.books, key)
		}
	}
	if err := w.flushBuffered(true); err != nil {
		return err
	}
	if stormErr != nil {
		return stormErr
	}
	return fmt.Errorf("%w: %s", errOrderbookResnapshotRequired, gapReason)
}

func (w *orderbookWriter) appendGapRow(book *orderbookBook, meta orderbookEventMeta, seq uint64, reason string, now time.Time) error {
	secID := book.secID
	if secID == 0 {
		secID = meta.SecID
	}
	row := orderbookEventRow{
		SchemaVersion: orderbookSchemaVersion,
		ObservedAt:    meta.ObservedAt,
		RecvTS:        meta.RecvTS,
		IngestedAt:    now.UTC().Truncate(time.Microsecond),
		SessionID:     book.key.SessionID,
		Seq:           seq,
		Board:         book.key.Board,
		SecCode:       book.key.SecCode,
		SecID:         secID,
		Kind:          orderbookKindGap,
		Side:          OrderbookSideNone,
		Price:         0,
		Qty:           0,
		Source:        "",
		Yield:         nil,
		Reason:        reason,
	}
	return w.appendEventRows([]orderbookEventRow{row})
}

func rawEventRows(meta orderbookEventMeta, kind string, levels []QuoteLevel) ([]orderbookEventRow, error) {
	rows := make([]orderbookEventRow, 0, len(levels))
	for i, level := range levels {
		if level.Buy == 0 && level.Sell == 0 {
			continue
		}
		if err := validateOrderbookPrice(level.Price); err != nil {
			return nil, fmt.Errorf("level %d: %w", i, err)
		}
		yield, err := quoteYieldPtr(level)
		if err != nil {
			return nil, fmt.Errorf("level %d: %w", i, err)
		}
		for _, side := range []struct {
			label string
			qty   int64
		}{
			{label: OrderbookSideBid, qty: level.Buy},
			{label: OrderbookSideAsk, qty: level.Sell},
		} {
			if side.qty == 0 {
				continue
			}
			if side.qty < -1 {
				return nil, fmt.Errorf("level %d: %w: negative %s qty %d", i, errOrderbookInvalidLevel, side.label, side.qty)
			}
			rows = append(rows, orderbookEventRow{
				SchemaVersion: orderbookSchemaVersion,
				ObservedAt:    meta.ObservedAt,
				RecvTS:        meta.RecvTS,
				SessionID:     meta.SessionID,
				Seq:           meta.Seq,
				Board:         meta.Board,
				SecCode:       meta.SecCode,
				SecID:         meta.SecID,
				Kind:          kind,
				Side:          side.label,
				Price:         level.Price,
				Qty:           side.qty,
				Source:        level.Source,
				Yield:         yield,
				Reason:        "",
			})
		}
	}
	return rows, nil
}

// rawRejectedEventRows preserves the raw observation of a rejected frame
// without applying it to the book. It never panics or invents values: an
// unrepresentable yield becomes NULL and adds an explicit reason suffix.
func rawRejectedEventRows(meta orderbookEventMeta, kind, reason string, levels []QuoteLevel) []orderbookEventRow {
	if reason == "" {
		reason = OrderbookReasonInvalidLevel
	}
	rows := make([]orderbookEventRow, 0, len(levels)*2)
	for _, level := range levels {
		for _, side := range []struct {
			label string
			qty   int64
		}{
			{label: OrderbookSideBid, qty: level.Buy},
			{label: OrderbookSideAsk, qty: level.Sell},
		} {
			if side.qty == 0 {
				continue
			}
			rowReason := reason
			var yield *int32
			if level.YieldValid {
				if int64(level.Yield) < math.MinInt32 || int64(level.Yield) > math.MaxInt32 {
					rowReason = reason + ":yield_overflow"
				} else {
					value := int32(level.Yield)
					yield = &value
				}
			}
			rows = append(rows, orderbookEventRow{
				SchemaVersion: orderbookSchemaVersion,
				ObservedAt:    meta.ObservedAt,
				RecvTS:        meta.RecvTS,
				SessionID:     meta.SessionID,
				Seq:           meta.Seq,
				Board:         meta.Board,
				SecCode:       meta.SecCode,
				SecID:         meta.SecID,
				Kind:          kind,
				Side:          side.label,
				Price:         level.Price,
				Qty:           side.qty,
				Source:        level.Source,
				Yield:         yield,
				Reason:        rowReason,
			})
		}
	}
	return rows
}

func (w *orderbookWriter) appendEventRows(rows []orderbookEventRow) error {
	if len(rows) == 0 {
		return nil
	}
	w.eventRows = append(w.eventRows, rows...)
	if len(w.eventRows) >= w.opts.BatchSize {
		return w.flushEvents(false)
	}
	return nil
}

func (w *orderbookWriter) appendBookSnapshot(book *orderbookBook, now time.Time) error {
	bidPx, bidQty, askPx, askQty, quality, reason := book.book.snapshotArrays()
	row := orderbookSnapshotRow{
		SchemaVersion: orderbookSchemaVersion,
		ObservedAt:    book.lastMeta.ObservedAt,
		RecvTS:        book.lastMeta.RecvTS,
		IngestedAt:    now.UTC().Truncate(time.Microsecond),
		SessionID:     book.key.SessionID,
		Board:         book.key.Board,
		SecCode:       book.key.SecCode,
		SecID:         book.secID,
		SourceSeq:     book.lastMeta.Seq,
		BidPx:         bidPx,
		BidQty:        bidQty,
		AskPx:         askPx,
		AskQty:        askQty,
		Quality:       quality,
		Reason:        reason,
	}
	book.dirty = false
	book.lastSnapshotAt = now
	w.snapshotRows = append(w.snapshotRows, row)
	if len(w.snapshotRows) >= w.opts.BatchSize {
		return w.flushSnapshots(false)
	}
	return nil
}

func (w *orderbookWriter) emitBookSnapshot(book *orderbookBook, now time.Time) error {
	return w.appendBookSnapshot(book, now)
}

func (w *orderbookWriter) emitDueSnapshots(now time.Time) error {
	for _, key := range w.sortedBookKeys() {
		book := w.books[key]
		if book == nil || !book.synced || !book.dirty {
			continue
		}
		if now.Sub(book.lastSnapshotAt) < w.opts.SnapshotEvery {
			continue
		}
		if err := w.emitBookSnapshot(book, now); err != nil {
			return err
		}
	}
	return nil
}

func (w *orderbookWriter) forceTrailingSnapshots(now time.Time) error {
	for _, key := range w.sortedBookKeys() {
		book := w.books[key]
		if book == nil || !book.synced || !book.dirty {
			continue
		}
		if book.secID == 0 {
			book.secID = book.lastMeta.SecID
		}
		if err := w.emitBookSnapshot(book, now); err != nil {
			return err
		}
	}
	return nil
}

func (w *orderbookWriter) nextTrailingDelay(now time.Time) (time.Duration, bool) {
	var next time.Time
	found := false
	for _, book := range w.books {
		if !book.synced || !book.dirty {
			continue
		}
		deadline := book.lastSnapshotAt.Add(w.opts.SnapshotEvery)
		if !found || deadline.Before(next) {
			next = deadline
			found = true
		}
	}
	if !found {
		return 0, false
	}
	delay := next.Sub(now)
	if delay < 0 {
		delay = 0
	}
	return delay, true
}

func (w *orderbookWriter) flushEvents(forceAll bool) error {
	for len(w.eventRows) > 0 {
		if !forceAll && len(w.eventRows) < w.opts.BatchSize {
			return nil
		}
		count := w.opts.BatchSize
		if count > len(w.eventRows) {
			count = len(w.eventRows)
		}
		rows := make([]orderbookEventRow, count)
		copy(rows, w.eventRows[:count])
		var zero orderbookEventRow
		for i := 0; i < count; i++ {
			w.eventRows[i] = zero
		}
		w.eventRows = w.eventRows[count:]
		ctx, cancel := context.WithTimeout(w.baseCtx, w.opts.InsertTimeout)
		err := insertOrderbookEventRows(ctx, rows)
		cancel()
		if err != nil {
			return fmt.Errorf("%w: events (%d rows): %v", errOrderbookInsertFailed, len(rows), err)
		}
	}
	return nil
}

func (w *orderbookWriter) flushSnapshots(forceAll bool) error {
	for len(w.snapshotRows) > 0 {
		if !forceAll && len(w.snapshotRows) < w.opts.BatchSize {
			return nil
		}
		count := w.opts.BatchSize
		if count > len(w.snapshotRows) {
			count = len(w.snapshotRows)
		}
		rows := make([]orderbookSnapshotRow, count)
		copy(rows, w.snapshotRows[:count])
		var zero orderbookSnapshotRow
		for i := 0; i < count; i++ {
			w.snapshotRows[i] = zero
		}
		w.snapshotRows = w.snapshotRows[count:]
		ctx, cancel := context.WithTimeout(w.baseCtx, w.opts.InsertTimeout)
		err := insertOrderbookSnapshotRows(ctx, rows)
		cancel()
		if err != nil {
			return fmt.Errorf("%w: snapshots (%d rows): %v", errOrderbookInsertFailed, len(rows), err)
		}
	}
	return nil
}

func (w *orderbookWriter) flushBuffered(forceAll bool) error {
	if err := w.flushEvents(forceAll); err != nil {
		return err
	}
	return w.flushSnapshots(forceAll)
}

func (w *orderbookWriter) attemptGapsOnInsertFailure() {
	now := w.now()
	var rows []orderbookEventRow
	for _, key := range w.sortedBookKeys() {
		book := w.books[key]
		if book == nil || !book.synced {
			continue
		}
		secID := book.secID
		if secID == 0 {
			secID = book.lastMeta.SecID
		}
		rows = append(rows, orderbookEventRow{
			SchemaVersion: orderbookSchemaVersion,
			ObservedAt:    now.Truncate(time.Millisecond),
			RecvTS:        now.Truncate(time.Microsecond),
			IngestedAt:    now.Truncate(time.Microsecond),
			SessionID:     key.SessionID,
			Seq:           w.lastSeq[key.SessionID] + 1,
			Board:         key.Board,
			SecCode:       key.SecCode,
			SecID:         secID,
			Kind:          orderbookKindGap,
			Side:          OrderbookSideNone,
			Reason:        OrderbookReasonInsertFailed,
		})
		delete(w.books, key)
	}
	if len(rows) == 0 || w.baseCtx.Err() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(w.baseCtx, w.opts.InsertTimeout)
	defer cancel()
	if err := insertOrderbookEventRows(ctx, rows); err != nil {
		log.Errorf("TRANSAQ orderbook: failed to record gap after insert failure (%d books): %v", len(rows), err)
	}
}
