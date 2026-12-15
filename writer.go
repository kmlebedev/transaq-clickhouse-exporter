package main

import (
	"context"
	"sync"
	"time"

	log "github.com/sirupsen/logrus"
)

const (
	tradeBatchSize     = 1000
	tradeFlushInterval = 500 * time.Millisecond
	// The legacy transaq_quotes sink receives one row per level of every
	// R_QUOTES frame (~800 rows/s with the full bond L2 pool), so it is batched
	// like trades instead of one INSERT per frame.
	quoteBatchSize     = 5000
	quoteFlushInterval = 500 * time.Millisecond
	dispatcherBuffer   = 256
	positionQueueSize  = 64
	positionSubTimeout = 30 * time.Second
	finalFlushTimeout  = 10 * time.Second
)

// rowBatcher collects rows into ClickHouse batches: providers deliver one
// trade or one order-book frame per event, and one insert per event would be
// both slow and hard on the server (a new part per insert). Write never blocks
// on ClickHouse; rows are flushed when a full batch is ready and on every tick.
type rowBatcher[R any] struct {
	name     string
	ctx      context.Context
	stop     chan struct{}
	done     chan struct{}
	once     sync.Once
	mu       sync.Mutex
	queue    []R
	wake     chan struct{}
	flush    time.Duration
	size     int
	nextWarn int
	insert   func(context.Context, []R) error
	inserted func([]R, time.Time)
	tick     func(time.Time)
}

func newRowBatcher[R any](ctx context.Context, name string, size int, flush time.Duration,
	insert func(context.Context, []R) error, inserted func([]R, time.Time), tick func(time.Time)) *rowBatcher[R] {
	batcher := &rowBatcher[R]{
		name:     name,
		ctx:      ctx,
		stop:     make(chan struct{}),
		done:     make(chan struct{}),
		wake:     make(chan struct{}, 1),
		flush:    flush,
		size:     size,
		nextWarn: 10 * size,
		insert:   insert,
		inserted: inserted,
		tick:     tick,
	}
	go batcher.run()
	return batcher
}

func (b *rowBatcher[R]) Write(rows ...R) {
	if len(rows) == 0 {
		return
	}
	b.mu.Lock()
	select {
	case <-b.stop:
		b.mu.Unlock()
		return
	default:
	}
	b.queue = append(b.queue, rows...)
	full := len(b.queue) >= b.size
	if len(b.queue) >= b.nextWarn {
		log.Warnf("TRANSAQ %s batch queue reached %d rows", b.name, len(b.queue))
		b.nextWarn *= 2
	}
	b.mu.Unlock()
	if !full {
		return
	}
	select {
	case b.wake <- struct{}{}:
	default:
	}
}

func (b *rowBatcher[R]) run() {
	defer close(b.done)
	ticker := time.NewTicker(b.flush)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			b.flushPending(context.WithoutCancel(b.ctx))
			return
		case <-b.stop:
			b.flushPending(context.WithoutCancel(b.ctx))
			return
		case <-b.wake:
			b.flushBatch()
		case now := <-ticker.C:
			b.flushPending(b.ctx)
			if b.tick != nil {
				b.tick(now)
			}
		}
	}
}

func (b *rowBatcher[R]) flushBatch() {
	for {
		b.mu.Lock()
		if len(b.queue) < b.size {
			b.mu.Unlock()
			return
		}
		rows := b.takeLocked(b.size)
		b.mu.Unlock()
		b.send(b.ctx, rows, "Insert")
	}
}

func (b *rowBatcher[R]) flushPending(ctx context.Context) {
	for {
		b.mu.Lock()
		rows := b.takeLocked(b.size)
		b.mu.Unlock()
		if len(rows) == 0 {
			return
		}
		b.send(ctx, rows, "Flush")
	}
}

func (b *rowBatcher[R]) send(ctx context.Context, rows []R, verb string) {
	insertCtx, cancel := context.WithTimeout(ctx, finalFlushTimeout)
	err := b.insert(insertCtx, rows)
	cancel()
	if err != nil {
		if ctx.Err() == nil {
			log.Errorf("%s TRANSAQ %s: %v", verb, b.name, err)
		}
		return
	}
	if b.inserted != nil {
		b.inserted(rows, time.Now())
	}
}

// takeLocked moves up to limit rows out of the queue. A fully drained queue
// keeps its backing array, so a steady stream does not reallocate per flush.
func (b *rowBatcher[R]) takeLocked(limit int) []R {
	if len(b.queue) == 0 {
		return nil
	}
	if limit > len(b.queue) {
		limit = len(b.queue)
	}
	rows := make([]R, limit)
	copy(rows, b.queue[:limit])
	rest := copy(b.queue, b.queue[limit:])
	clear(b.queue[rest:])
	b.queue = b.queue[:rest]
	return rows
}

func (b *rowBatcher[R]) Close() {
	b.once.Do(func() { close(b.stop) })
	<-b.done
}

// tradeBatcher batches native trades and feeds the optional latency tracer.
type tradeBatcher struct {
	*rowBatcher[tradeRow]
	latency *latencyTracer
}

func newTradeBatcher(ctx context.Context, flush time.Duration, latency *latencyTracer) *tradeBatcher {
	return &tradeBatcher{
		rowBatcher: newRowBatcher(ctx, "trades", tradeBatchSize, flush, insertTradeRows, latency.Observe, latency.Flush),
		latency:    latency,
	}
}

func (b *tradeBatcher) Write(event TradeEvent) {
	row := tradeRowFromEvent(event)
	if row.EnqueuedAt.IsZero() {
		row.EnqueuedAt = time.Now()
	}
	b.rowBatcher.Write(row)
}

// eventDispatcher owns the per-session ClickHouse writers. Provider events are
// enqueued here, so the provider poll loop never waits for ClickHouse.
type eventDispatcher struct {
	ctx        context.Context
	cancel     context.CancelFunc
	wg         sync.WaitGroup
	cfg        exportConfig
	trades     *tradeBatcher
	quotes     *rowBatcher[quoteRow]
	quotations chan QuotationEvent
	candles    chan CandlesEvent
	positions  *positionSubscriber
	orderbook  *orderbookWriter
	// catalogAdded handles CatalogAddedEvent in the session goroutine; an
	// error ends the session so the supervisor reopens it.
	catalogAdded func([]Security) error

	fatalMu          sync.Mutex
	onOrderbookFatal func(error)
}

func newEventDispatcher(parent context.Context, cfg exportConfig, sub Subscriber, subscribed []Symbol) *eventDispatcher {
	return newEventDispatcherWithBreaker(parent, cfg, sub, subscribed, nil)
}

func newEventDispatcherWithBreaker(parent context.Context, cfg exportConfig, sub Subscriber, subscribed []Symbol, breaker *orderbookStormBreaker) *eventDispatcher {
	ctx, cancel := context.WithCancel(parent)
	var latency *latencyTracer
	if cfg.LatencyTrace {
		latency = newLatencyTracer()
	}
	dispatcher := &eventDispatcher{
		ctx:        ctx,
		cancel:     cancel,
		cfg:        cfg,
		trades:     newTradeBatcher(ctx, tradeFlushInterval, latency),
		quotes:     newRowBatcher(ctx, "quotes", quoteBatchSize, quoteFlushInterval, insertQuoteRows, nil, nil),
		quotations: make(chan QuotationEvent, dispatcherBuffer),
		candles:    make(chan CandlesEvent, dispatcherBuffer),
	}
	// The L2 writer (its goroutine, flush ticker and buffers) exists only when
	// the orderbook feed is configured; Handle never routes events to it
	// otherwise.
	if orderbookEnabled(cfg) {
		settings := orderbookSettingsFromEnv()
		dispatcher.orderbook = newOrderbookWriter(orderbookWriterOptions{
			BatchSize:        settings.BatchSize,
			FlushEvery:       settings.FlushEvery,
			SnapshotEvery:    settings.SnapshotEvery,
			OrderbookEnabled: true,
			OnFatal:          dispatcher.handleOrderbookFatal,
			Breaker:          breaker,
		})
	}
	aggregator := newQuotationAggregator()
	startQueuedWorker(ctx, &dispatcher.wg, "quotations", dispatcher.quotations, func(ctx context.Context, event QuotationEvent) error {
		return insertCandleRows(ctx, aggregator.Apply(event, time.Now()))
	})
	startQueuedWorker(ctx, &dispatcher.wg, "candles", dispatcher.candles, func(ctx context.Context, event CandlesEvent) error {
		return insertCandleRows(ctx, candleRowsFromEvent(event))
	})
	if sub != nil {
		dispatcher.positions = newPositionSubscriber(ctx, sub, subscribed)
	}
	return dispatcher
}

func (d *eventDispatcher) handleOrderbookFatal(err error) {
	d.fatalMu.Lock()
	handler := d.onOrderbookFatal
	d.fatalMu.Unlock()
	if handler != nil {
		handler(err)
	}
}

func (d *eventDispatcher) SetOrderbookFatalHandler(handler func(error)) {
	d.fatalMu.Lock()
	d.onOrderbookFatal = handler
	d.fatalMu.Unlock()
}

func (d *eventDispatcher) OrderbookSessionFailed(reason string) {
	if d.orderbook != nil {
		d.orderbook.SessionFailed(reason)
	}
}

func (d *eventDispatcher) OrderbookErr() error {
	if d.orderbook == nil {
		return nil
	}
	return d.orderbook.Err()
}

func (d *eventDispatcher) Handle(event Event) error {
	switch event := event.(type) {
	case TradeEvent:
		d.trades.Write(event)
	case QuotesEvent:
		d.quotes.Write(quoteRowsFromEvent(event)...)
		if d.orderbook != nil {
			if err := d.orderbook.Push(event); err != nil {
				return err
			}
		}
	case QuotationEvent:
		d.sendQuotations(event)
	case CandlesEvent:
		d.sendCandles(event)
	case PositionEvent:
		if d.cfg.Positions && d.positions != nil {
			d.positions.Add(event.Symbol)
		}
	case CatalogAddedEvent:
		if d.catalogAdded != nil {
			return d.catalogAdded(event.Securities)
		}
	case SecInfoUpdateEvent:
		log.Debugf("secInfoUpd %s", event.Symbol)
	case StatusEvent:
		logStatusEvent(event)
		if d.orderbook != nil {
			if err := d.orderbook.Push(event); err != nil {
				return err
			}
		}
	case UnknownEvent:
		log.Warnf("TRANSAQ unknown record tag %#02x at offset %d", event.Tag, event.Offset)
	default:
		log.Debugf("TRANSAQ event %T ignored", event)
	}
	return nil
}

func (d *eventDispatcher) sendQuotations(event QuotationEvent) {
	select {
	case d.quotations <- event:
	case <-d.ctx.Done():
	}
}

func (d *eventDispatcher) sendCandles(event CandlesEvent) {
	select {
	case d.candles <- event:
	case <-d.ctx.Done():
	}
}

// WriteCandles is used by the history workers, which do not come through the
// provider event stream.
func (d *eventDispatcher) WriteCandles(secCode string, period int, items []Candle) {
	if len(items) == 0 {
		return
	}
	d.sendCandles(CandlesEvent{SecCode: secCode, Period: period, Items: items})
}

func (d *eventDispatcher) Close() error {
	d.cancel()
	if d.positions != nil {
		d.positions.Close()
	}
	d.wg.Wait()
	d.trades.Close()
	d.quotes.Close()
	d.trades.latency.FlushAll()
	if d.orderbook != nil {
		return d.orderbook.Close()
	}
	return nil
}

func logStatusEvent(event StatusEvent) {
	switch {
	case event.Err != "":
		log.Warnf("TRANSAQ session status: %s", event.Err)
	case event.Recover:
		log.Warnf("TRANSAQ connection lost, recovering")
	case event.Connected:
		log.Infof("TRANSAQ connected")
	default:
		log.Infof("TRANSAQ session status: %+v", event)
	}
}

func tradeRowFromEvent(event TradeEvent) tradeRow {
	return tradeRow{
		Time:         event.Time,
		SecID:        event.SecID,
		SecCode:      event.SecCode,
		TradeNo:      event.TradeNo,
		Board:        event.Board,
		Price:        event.Price,
		Quantity:     event.Quantity,
		BuySell:      event.BuySell,
		OpenInterest: event.OpenInterest,
		Period:       event.Period,
		ReceivedAt:   event.ReceivedAt,
	}
}

func quoteRowsFromEvent(event QuotesEvent) []quoteRow {
	rows := make([]quoteRow, 0, len(event.Levels))
	for _, level := range event.Levels {
		rows = append(rows, quoteRow{
			Time:    event.Time,
			SecID:   event.SecID,
			Board:   event.Board,
			SecCode: event.SecCode,
			Price:   level.Price,
			Source:  level.Source,
			Yield:   clampInt8(int64(level.Yield)),
			Buy:     clampInt16(level.Buy),
			Sell:    clampInt16(level.Sell),
		})
	}
	return rows
}

func candleRowsFromEvent(event CandlesEvent) []candleRow {
	return candleRows(event.SecCode, event.Period, event.Items)
}

func candleRows(secCode string, period int, items []Candle) []candleRow {
	rows := make([]candleRow, 0, len(items))
	for _, candle := range items {
		if !validCandleTime(candle.Time) {
			continue
		}
		rows = append(rows, candleRow{
			Time:    candle.Time,
			SecCode: secCode,
			Period:  uint16(period),
			Open:    candle.Open,
			Close:   candle.Close,
			High:    candle.High,
			Low:     candle.Low,
			Volume:  clampUint64(candle.Volume),
		})
	}
	return rows
}

// positionSubscriber subscribes the alltrades feed of a symbol that appeared in
// the position stream after the session start. Failures are logged: the next
// session rebuilds the plan from the loaded positions.
type positionSubscriber struct {
	sub  Subscriber
	ctx  context.Context
	in   chan Symbol
	stop chan struct{}
	once sync.Once
	wg   sync.WaitGroup
	mu   sync.Mutex
	seen map[Symbol]struct{}
}

func newPositionSubscriber(ctx context.Context, sub Subscriber, initial []Symbol) *positionSubscriber {
	subscriber := &positionSubscriber{
		sub:  sub,
		ctx:  ctx,
		in:   make(chan Symbol, positionQueueSize),
		stop: make(chan struct{}),
		seen: make(map[Symbol]struct{}, len(initial)),
	}
	for _, symbol := range initial {
		subscriber.seen[symbol] = struct{}{}
	}
	subscriber.wg.Add(1)
	go subscriber.run()
	return subscriber
}

func (p *positionSubscriber) Add(symbol Symbol) {
	p.mu.Lock()
	if _, exists := p.seen[symbol]; exists {
		p.mu.Unlock()
		return
	}
	p.seen[symbol] = struct{}{}
	p.mu.Unlock()
	select {
	case p.in <- symbol:
		return
	case <-p.ctx.Done():
	case <-p.stop:
	default:
	}
	// The queue is full (or the worker is gone): forget the mark so a later
	// position event can retry the subscription.
	p.mu.Lock()
	delete(p.seen, symbol)
	p.mu.Unlock()
	log.Warnf("TRANSAQ position subscription queue is full; skipping %s", symbol)
}

func (p *positionSubscriber) run() {
	defer p.wg.Done()
	for {
		select {
		case <-p.ctx.Done():
			return
		case <-p.stop:
			return
		case symbol := <-p.in:
			ctx, cancel := context.WithTimeout(p.ctx, positionSubTimeout)
			err := p.sub.Subscribe(ctx, Subscription{AllTrades: []Symbol{symbol}})
			cancel()
			if err != nil && p.ctx.Err() == nil {
				log.Warnf("Subscribe position %s: %v", symbol, err)
			}
		}
	}
}

func (p *positionSubscriber) Close() {
	p.once.Do(func() { close(p.stop) })
	p.wg.Wait()
}
