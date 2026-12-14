package main

import (
	"context"
	"errors"
	"fmt"
	"os"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	EnvOrderbookBatchSize  = "EXPORT_ORDERBOOK_BATCH_SIZE"
	EnvOrderbookFlushMS    = "EXPORT_ORDERBOOK_FLUSH_MS"
	EnvOrderbookSnapshotMS = "EXPORT_ORDERBOOK_SNAPSHOT_MS"

	defaultOrderbookBatchSize  = 1000
	defaultOrderbookFlushMS    = 500
	defaultOrderbookSnapshotMS = 1000

	orderbookInsertTimeout      = 10 * time.Second
	orderbookCloseTimeout       = 5 * time.Second
	orderbookResubscribeTimeout = 30 * time.Second
)

var (
	errOrderbookWriterClosed   = errors.New("orderbook writer is closed")
	errOrderbookInsertFailed   = errors.New("orderbook insert failed")
	errOrderbookResubscribeErr = errors.New("orderbook resubscribe failed")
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

type orderbookWriterOptions struct {
	BatchSize     int
	FlushEvery    time.Duration
	SnapshotEvery time.Duration
	InsertTimeout time.Duration
	CloseTimeout  time.Duration
	Symbols       []Symbol
	Resubscribe   func(context.Context, []Symbol) error
	OnFatal       func(error)
	Now           func() time.Time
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
	opts      orderbookWriterOptions
	baseCtx   context.Context
	cancel    context.CancelFunc
	mu        sync.Mutex
	queue     []orderbookQueueItem
	wake      chan struct{}
	stop      chan struct{}
	done      chan struct{}
	closeOnce sync.Once
	stopped   bool
	err       error
	fatal     bool

	symbolsMu         sync.RWMutex
	configuredSymbols []Symbol

	books              map[bookKey]*orderbookBook
	lastSeq            map[string]uint64
	seenSession        map[string]bool
	retiredSessions    map[string]bool
	knownSymbols       map[Symbol]struct{}
	pendingResubscribe bool
	eventRows          []orderbookEventRow
	snapshotRows       []orderbookSnapshotRow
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
	ctx, cancel := context.WithCancel(context.Background())
	writer := &orderbookWriter{
		opts:            opts,
		baseCtx:         ctx,
		cancel:          cancel,
		wake:            make(chan struct{}, 1),
		stop:            make(chan struct{}),
		done:            make(chan struct{}),
		books:           make(map[bookKey]*orderbookBook),
		lastSeq:         make(map[string]uint64),
		retiredSessions: make(map[string]bool),
		knownSymbols:    make(map[Symbol]struct{}),
	}
	writer.SetSymbols(opts.Symbols)
	go writer.run()
	return writer
}

func (w *orderbookWriter) now() time.Time {
	return w.opts.Now().UTC()
}

func (w *orderbookWriter) SetSymbols(symbols []Symbol) {
	w.symbolsMu.Lock()
	defer w.symbolsMu.Unlock()
	w.configuredSymbols = dedupeSymbols(symbols)
}

func (w *orderbookWriter) configuredSymbolsSnapshot() []Symbol {
	w.symbolsMu.RLock()
	defer w.symbolsMu.RUnlock()
	out := make([]Symbol, len(w.configuredSymbols))
	copy(out, w.configuredSymbols)
	return out
}

func dedupeSymbols(symbols []Symbol) []Symbol {
	seen := make(map[Symbol]struct{}, len(symbols))
	out := make([]Symbol, 0, len(symbols))
	for _, symbol := range symbols {
		if symbol.Board == "" || symbol.SecCode == "" {
			continue
		}
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		out = append(out, symbol)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Board != out[j].Board {
			return out[i].Board < out[j].Board
		}
		return out[i].SecCode < out[j].SecCode
	})
	return out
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
		// Give the worker a short bounded grace period to observe the cancelled
		// insert context and release its ClickHouse connection.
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
		meta := normalizeOrderbookMeta("", 0, now, now, 0, "", "", now)
		return w.gapAllSessions(0, meta, item.reason, false, now)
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

func (w *orderbookWriter) resubscribeSymbols(extra ...Symbol) []Symbol {
	set := make(map[Symbol]struct{})
	for _, symbol := range w.configuredSymbolsSnapshot() {
		set[symbol] = struct{}{}
	}
	for symbol := range w.knownSymbols {
		set[symbol] = struct{}{}
	}
	for _, symbol := range extra {
		if symbol.Board != "" && symbol.SecCode != "" {
			set[symbol] = struct{}{}
		}
	}
	out := make([]Symbol, 0, len(set))
	for symbol := range set {
		out = append(out, symbol)
	}
	return dedupeSymbols(out)
}

func (w *orderbookWriter) doResubscribe(symbols []Symbol) error {
	if len(symbols) == 0 || w.opts.Resubscribe == nil {
		return nil
	}
	log.Infof("TRANSAQ orderbook resubscribe: %d symbols", len(symbols))
	ctx, cancel := context.WithTimeout(w.baseCtx, orderbookResubscribeTimeout)
	defer cancel()
	if err := w.opts.Resubscribe(ctx, symbols); err != nil {
		if w.baseCtx.Err() != nil {
			return fmt.Errorf("%w: %w", errOrderbookResubscribeErr, w.baseCtx.Err())
		}
		return fmt.Errorf("%w: %v", errOrderbookResubscribeErr, err)
	}
	return nil
}

func (w *orderbookWriter) completePendingResubscribe() error {
	if !w.pendingResubscribe {
		return nil
	}
	w.pendingResubscribe = false
	return w.doResubscribe(w.resubscribeSymbols())
}

func (w *orderbookWriter) processStatus(event StatusEvent, now time.Time) error {
	meta := normalizeOrderbookMeta(event.SessionID, 0, event.ObservedAt, event.RecvTS, 0, "", "", now)
	switch {
	case event.Recover:
		if event.SessionID != "" {
			if err := w.gapSession(event.SessionID, 0, meta, OrderbookReasonRecover, false, now); err != nil {
				return err
			}
		} else {
			if err := w.gapAllSessions(0, meta, OrderbookReasonRecover, false, now); err != nil {
				return err
			}
		}
		w.pendingResubscribe = true
		return nil
	case event.Err != "" || !event.Connected:
		w.pendingResubscribe = false
		if event.SessionID != "" {
			return w.gapSession(event.SessionID, 0, meta, OrderbookReasonSessionError, false, now)
		}
		return w.gapAllSessions(0, meta, OrderbookReasonSessionError, false, now)
	default:
		return w.completePendingResubscribe()
	}
}

func (w *orderbookWriter) gapOtherSessions(currentSession string, meta orderbookEventMeta, now time.Time) error {
	sessions := make(map[string]struct{})
	for key := range w.books {
		if key.SessionID != currentSession {
			sessions[key.SessionID] = struct{}{}
		}
	}
	if len(sessions) == 0 {
		return nil
	}
	ordered := make([]string, 0, len(sessions))
	for session := range sessions {
		ordered = append(ordered, session)
	}
	sort.Strings(ordered)
	for _, session := range ordered {
		if err := w.gapSession(session, 0, meta, OrderbookReasonSessionChanged, false, now); err != nil {
			return err
		}
	}
	return nil
}

func (w *orderbookWriter) gapAllSessions(gapSeq uint64, meta orderbookEventMeta, reason string, keepBooks bool, now time.Time) error {
	sessions := make(map[string]struct{})
	for key := range w.books {
		sessions[key.SessionID] = struct{}{}
	}
	ordered := make([]string, 0, len(sessions))
	for session := range sessions {
		ordered = append(ordered, session)
	}
	sort.Strings(ordered)
	for _, session := range ordered {
		sessionMeta := meta
		sessionMeta.SessionID = session
		if err := w.gapSession(session, gapSeq, sessionMeta, reason, keepBooks, now); err != nil {
			return err
		}
	}
	return nil
}

func (w *orderbookWriter) gapSession(sessionID string, gapSeq uint64, meta orderbookEventMeta, reason string, keepBooks bool, now time.Time) error {
	for _, key := range w.sortedBookKeys() {
		if key.SessionID != sessionID {
			continue
		}
		book := w.books[key]
		if book == nil {
			continue
		}
		if book.synced {
			if book.dirty {
				if err := w.emitBookSnapshot(book, now); err != nil {
					return err
				}
			}
			seq := gapSeq
			if seq == 0 {
				seq = w.lastSeq[key.SessionID] + 1
			}
			if err := w.appendGapRow(book, meta, seq, reason, now); err != nil {
				return err
			}
		}
		if keepBooks {
			book.book.invalidate()
			book.synced = false
			book.dirty = false
			book.lastMeta = meta
		} else {
			delete(w.books, key)
		}
	}
	if !keepBooks && sessionID != "" {
		w.retiredSessions[sessionID] = true
	}
	return nil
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

func (w *orderbookWriter) processQuotes(event QuotesEvent) error {
	if event.SessionID == "" || event.Board == "" || event.SecCode == "" {
		log.Warnf("TRANSAQ orderbook: quotes event with empty identity dropped (session=%q board=%q sec_code=%q)",
			event.SessionID, event.Board, event.SecCode)
		return nil
	}
	now := w.now()
	meta := normalizeOrderbookMeta(event.SessionID, event.Seq, event.ObservedAt, event.RecvTS,
		event.SecID, event.Board, event.SecCode, now)
	if w.retiredSessions[event.SessionID] {
		log.Warnf("TRANSAQ orderbook: stale quote frame for retired session %s dropped", event.SessionID)
		return nil
	}
	if err := w.gapOtherSessions(event.SessionID, meta, now); err != nil {
		return err
	}

	last := w.lastSeq[event.SessionID]
	expected := last + 1
	if event.Seq != expected {
		log.Warnf("TRANSAQ orderbook: sequence gap on session %s board=%s sec_code=%s: expected %d got %d",
			event.SessionID, event.Board, event.SecCode, expected, event.Seq)
		w.knownSymbols[Symbol{Board: event.Board, SecCode: event.SecCode}] = struct{}{}
		if err := w.gapSession(event.SessionID, expected, meta, OrderbookReasonSeqGap, true, now); err != nil {
			return err
		}
		if event.Seq > last {
			w.lastSeq[event.SessionID] = event.Seq
		}
		return w.doResubscribe(w.resubscribeSymbols())
	}

	w.lastSeq[event.SessionID] = event.Seq
	if err := w.completePendingResubscribe(); err != nil {
		return err
	}

	symbol := Symbol{Board: event.Board, SecCode: event.SecCode}
	w.knownSymbols[symbol] = struct{}{}
	key := bookKey{SessionID: event.SessionID, Board: event.Board, SecCode: event.SecCode}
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
			return w.invalidateBook(book, meta, event.Seq, orderbookInvalidReason(err), now)
		}
		book.book = next
		book.synced = true
		book.secID = event.SecID
		book.lastMeta = meta
		book.dirty = false
		rawRows, err := rawEventRows(meta, orderbookKindSnapshot, event.Levels)
		if err != nil {
			return w.invalidateBook(book, meta, event.Seq, orderbookInvalidReason(err), now)
		}
		if err := w.appendEventRows(rawRows); err != nil {
			return err
		}
		book.lastSnapshotAt = now
		return w.appendBookSnapshot(book, now)
	}

	if err := book.book.applyDelta(event.Levels); err != nil {
		return w.invalidateBook(book, meta, event.Seq, orderbookInvalidReason(err), now)
	}
	rawRows, err := rawEventRows(meta, orderbookKindDelta, event.Levels)
	if err != nil {
		return w.invalidateBook(book, meta, event.Seq, orderbookInvalidReason(err), now)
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

func (w *orderbookWriter) invalidateBook(book *orderbookBook, meta orderbookEventMeta, gapSeq uint64, reason string, now time.Time) error {
	if book.dirty {
		if err := w.emitBookSnapshot(book, now); err != nil {
			return err
		}
	}
	if err := w.appendGapRow(book, meta, gapSeq, reason, now); err != nil {
		return err
	}
	book.book.invalidate()
	book.synced = false
	book.dirty = false
	book.lastMeta = meta
	if meta.SecID != 0 {
		book.secID = meta.SecID
	}
	return w.doResubscribe([]Symbol{{Board: book.key.Board, SecCode: book.key.SecCode}})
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
