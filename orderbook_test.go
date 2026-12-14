package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/column"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const (
	obSession1 = "11111111-1111-4111-8111-111111111111"
	obSession2 = "22222222-2222-4222-8222-222222222222"
)

type obFakeBatch struct {
	conn       *obFakeConn
	query      string
	ctx        context.Context
	token      string
	rows       [][]any
	sent       bool
	aborted    bool
	closed     bool
	sendCalls  int
	appendErr  error
	abortErr   error
	sendErr    error
	sendAlways error
}

func (b *obFakeBatch) Append(values ...any) error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	if b.appendErr != nil {
		return b.appendErr
	}
	if b.sent {
		return errors.New("batch already sent")
	}
	copied := make([]any, len(values))
	copy(copied, values)
	b.rows = append(b.rows, copied)
	return nil
}

func (b *obFakeBatch) AppendStruct(any) error        { return nil }
func (b *obFakeBatch) Column(int) driver.BatchColumn { return nil }
func (b *obFakeBatch) Flush() error                  { return nil }
func (b *obFakeBatch) Columns() []column.Interface   { return nil }
func (b *obFakeBatch) Rows() int {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	return len(b.rows)
}
func (b *obFakeBatch) IsSent() bool {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	return b.sent
}

func (b *obFakeBatch) Abort() error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	b.aborted = true
	b.sent = true
	return b.abortErr
}

func (b *obFakeBatch) Close() error {
	b.conn.mu.Lock()
	defer b.conn.mu.Unlock()
	b.closed = true
	return nil
}

func (b *obFakeBatch) Send() error {
	b.conn.mu.Lock()
	b.sendCalls++
	block := b.conn.blockSend
	blockCh := b.conn.blockCh
	err := b.sendErr
	if err == nil && b.conn.failNextSends > 0 {
		b.conn.failNextSends--
		err = b.conn.failSendErr
	}
	if err == nil {
		err = b.sendAlways
	}
	b.conn.mu.Unlock()
	if block {
		select {
		case <-blockCh:
		case <-b.ctx.Done():
			return b.ctx.Err()
		}
	}
	if err != nil {
		return err
	}
	b.conn.mu.Lock()
	b.sent = true
	b.conn.mu.Unlock()
	return nil
}

type obFakeConn struct {
	driver.Conn
	mu            sync.Mutex
	batches       []*obFakeBatch
	queries       []string
	failNextSends int
	failSendErr   error
	appendErr     error
	abortErr      error
	blockSend     bool
	blockCh       chan struct{}
}

func newObFakeConn() *obFakeConn {
	return &obFakeConn{blockCh: make(chan struct{})}
}

func (c *obFakeConn) PrepareBatch(ctx context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	batch := &obFakeBatch{
		conn:      c,
		query:     query,
		ctx:       ctx,
		token:     orderbookDedupTokenFromContext(ctx),
		appendErr: c.appendErr,
		abortErr:  c.abortErr,
	}
	c.batches = append(c.batches, batch)
	c.queries = append(c.queries, query)
	return batch, nil
}

func (c *obFakeConn) batchesFor(query string) []*obFakeBatch {
	c.mu.Lock()
	defer c.mu.Unlock()
	var out []*obFakeBatch
	for _, batch := range c.batches {
		if batch.query == query {
			out = append(out, batch)
		}
	}
	return out
}

func (c *obFakeConn) rowsFor(query string) [][]any {
	batches := c.batchesFor(query)
	var rows [][]any
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, batch := range batches {
		if !batch.sent {
			continue
		}
		for _, row := range batch.rows {
			rows = append(rows, row)
		}
	}
	return rows
}

func (c *obFakeConn) tokensFor(query string) []string {
	batches := c.batchesFor(query)
	var tokens []string
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, batch := range batches {
		tokens = append(tokens, batch.token)
	}
	return tokens
}

func waitForOb(t *testing.T, timeout time.Duration, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func useObFakeConn(t *testing.T, fake *obFakeConn) {
	t.Helper()
	previous := connect
	connect = fake
	t.Cleanup(func() { connect = previous })
}

func obEvent(session string, seq uint64, board, code string, levels ...QuoteLevel) QuotesEvent {
	now := time.Now().UTC()
	return QuotesEvent{
		SessionID:  session,
		Seq:        seq,
		ObservedAt: now.Truncate(time.Millisecond),
		RecvTS:     now.Truncate(time.Microsecond),
		SecID:      10,
		Board:      board,
		SecCode:    code,
		Levels:     levels,
	}
}

func obStatus(connected, recover bool, session string, errText string) StatusEvent {
	now := time.Now().UTC()
	return StatusEvent{
		Connected:  connected,
		Recover:    recover,
		Err:        errText,
		SessionID:  session,
		ObservedAt: now.Truncate(time.Millisecond),
		RecvTS:     now.Truncate(time.Microsecond),
	}
}

func obOptions(snapshotEvery time.Duration) orderbookWriterOptions {
	return orderbookWriterOptions{
		BatchSize:     1000,
		FlushEvery:    time.Hour,
		SnapshotEvery: snapshotEvery,
		InsertTimeout: time.Second,
		CloseTimeout:  2 * time.Second,
	}
}

func obBid(price float64, qty int64, source string) QuoteLevel {
	return QuoteLevel{Price: price, Source: source, Buy: qty}
}

func obAsk(price float64, qty int64, source string) QuoteLevel {
	return QuoteLevel{Price: price, Source: source, Sell: qty}
}

func obDeleteBid(price float64, source string) QuoteLevel {
	return QuoteLevel{Price: price, Source: source, Buy: -1}
}

func obDeleteAsk(price float64, source string) QuoteLevel {
	return QuoteLevel{Price: price, Source: source, Sell: -1}
}

func TestOrderbookDDLAndSettings(t *testing.T) {
	for _, want := range []struct{ ddl, substr string }{
		{orderbookEventsDDL, "CREATE TABLE IF NOT EXISTS transaq_orderbook_events"},
		{orderbookEventsDDL, "schema_version UInt8"},
		{orderbookEventsDDL, "observed_at DateTime64(3,'UTC')"},
		{orderbookEventsDDL, "recv_ts DateTime64(6,'UTC')"},
		{orderbookEventsDDL, "ingested_at DateTime64(6,'UTC')"},
		{orderbookEventsDDL, "session_id UUID"},
		{orderbookEventsDDL, "seq UInt64"},
		{orderbookEventsDDL, "kind Enum8('snapshot'=1,'delta'=2,'gap'=3)"},
		{orderbookEventsDDL, "side Enum8('none'=0,'bid'=1,'ask'=2)"},
		{orderbookEventsDDL, "price Float64"},
		{orderbookEventsDDL, "qty Int64"},
		{orderbookEventsDDL, "yield Nullable(Int32)"},
		{orderbookEventsDDL, "ENGINE = ReplacingMergeTree(ingested_at)"},
		{orderbookEventsDDL, "PARTITION BY toYYYYMMDD(observed_at)"},
		{orderbookEventsDDL, "ORDER BY (board, sec_code, observed_at, session_id, seq, side, price)"},
		{orderbookEventsDDL, "TTL observed_at + INTERVAL 90 DAY"},
		{orderbookSnapshotsDDL, "CREATE TABLE IF NOT EXISTS transaq_orderbook_snapshots"},
		{orderbookSnapshotsDDL, "source_seq UInt64"},
		{orderbookSnapshotsDDL, "bid_px Array(Float64)"},
		{orderbookSnapshotsDDL, "bid_qty Array(Int64)"},
		{orderbookSnapshotsDDL, "ask_px Array(Float64)"},
		{orderbookSnapshotsDDL, "ask_qty Array(Int64)"},
		{orderbookSnapshotsDDL, "quality LowCardinality(String)"},
		{orderbookSnapshotsDDL, "reason LowCardinality(String)"},
		{orderbookSnapshotsDDL, "CODEC(ZSTD(3))"},
		{orderbookSnapshotsDDL, "ORDER BY (board, sec_code, observed_at, session_id, source_seq)"},
		{orderbookSnapshotsDDL, "TTL observed_at + INTERVAL 400 DAY"},
	} {
		if !strings.Contains(want.ddl, want.substr) {
			t.Fatalf("DDL missing %q:\n%s", want.substr, want.ddl)
		}
	}
	forbiddenType := regexp.MustCompile(`\b(Float32|Int16)\b`)
	for _, ddl := range []string{orderbookEventsDDL, orderbookSnapshotsDDL} {
		if forbiddenType.MatchString(ddl) {
			t.Fatalf("new orderbook DDL must not use Float32/Int16:\n%s", ddl)
		}
	}
	foundEvents, foundSnapshots := false, false
	for _, ddl := range clickhouseSchemaDDLs {
		if strings.Contains(ddl, "transaq_orderbook_events") {
			foundEvents = true
		}
		if strings.Contains(ddl, "transaq_orderbook_snapshots") {
			foundSnapshots = true
		}
	}
	if !foundEvents || !foundSnapshots {
		t.Fatal("openClickHouse schema list must create both orderbook tables even with orderbook disabled")
	}

	t.Setenv(EnvOrderbookBatchSize, "")
	t.Setenv(EnvOrderbookFlushMS, "")
	t.Setenv(EnvOrderbookSnapshotMS, "")
	settings := orderbookSettingsFromEnv()
	if settings.BatchSize != 1000 || settings.FlushEvery != 500*time.Millisecond || settings.SnapshotEvery != time.Second {
		t.Fatalf("default orderbook settings = %+v", settings)
	}
	t.Setenv(EnvOrderbookBatchSize, "17")
	t.Setenv(EnvOrderbookFlushMS, "25")
	t.Setenv(EnvOrderbookSnapshotMS, "75")
	settings = orderbookSettingsFromEnv()
	if settings.BatchSize != 17 || settings.FlushEvery != 25*time.Millisecond || settings.SnapshotEvery != 75*time.Millisecond {
		t.Fatalf("custom orderbook settings = %+v", settings)
	}
}

func TestOrderbookSnapshotDeltaDeletionSourceAndYieldPresence(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	writer.SetSymbols([]Symbol{{Board: "TQCB", SecCode: "BOND1"}})

	snapshot := obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(100.25, 10, "MMBR"),
		obBid(100.10, 5, ""),
		obAsk(100.50, 20, "MMBR"),
	)
	if err := writer.Push(snapshot); err != nil {
		t.Fatal(err)
	}
	// Delta updates an existing source-aware level, removes an ask by
	// (side, price, source) and adds another source at the same price.
	delta := obEvent(obSession1, 2, "TQCB", "BOND1",
		QuoteLevel{Price: 100.25, Source: "MMBR", Yield: 0, YieldValid: true, Buy: 15},
		obBid(100.10, 5, "OTHER"),
		obDeleteAsk(100.50, "MMBR"),
	)
	if err := writer.Push(delta); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	eventRows := fake.rowsFor(ChOrderbookEventsInsertQuery)
	var snapshotRows, deltaRows int
	var deletionRow []any
	var yieldNullRow, yieldZeroRow []any
	for _, row := range eventRows {
		if len(row) != 16 {
			t.Fatalf("event row columns = %d, want 16: %#v", len(row), row)
		}
		kind := row[9]
		switch kind {
		case "snapshot":
			snapshotRows++
			if row[4] != obSession1 || row[5].(uint64) != 1 || row[6] != "TQCB" || row[7] != "BOND1" {
				t.Fatalf("snapshot row identity = %#v", row)
			}
			if row[11].(float64) == 100.10 && row[14] == nil {
				yieldNullRow = row
			}
			if row[11].(float64) == 100.25 && row[14] != nil {
				t.Fatalf("missing yield must be NULL, got %#v", row[14])
			}
		case "delta":
			deltaRows++
			if row[5].(uint64) != 2 {
				t.Fatalf("delta row seq = %v", row[5])
			}
			if row[12].(int64) == -1 {
				if row[10] != "ask" || row[11].(float64) != 100.50 || row[13] != "MMBR" {
					t.Fatalf("deletion row lost identity: %#v", row)
				}
				deletionRow = row
			}
			if row[11].(float64) == 100.25 && row[13] == "MMBR" {
				if row[12].(int64) != 15 || row[14] == nil || row[14].(int32) != 0 {
					t.Fatalf("delta yield presence = %#v, want present 0", row)
				}
				yieldZeroRow = row
			}
		default:
			t.Fatalf("unexpected raw event kind %#v", kind)
		}
	}
	if snapshotRows != 3 || deltaRows != 3 {
		t.Fatalf("raw rows snapshot/delta = %d/%d, want 3/3", snapshotRows, deltaRows)
	}
	if deletionRow == nil {
		t.Fatal("raw deletion marker qty=-1 was not preserved")
	}
	if yieldNullRow == nil || yieldZeroRow == nil {
		t.Fatalf("yield presence rows null/zero = %#v / %#v", yieldNullRow, yieldZeroRow)
	}

	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshot rows = %d, want first + trailing on Close", len(snaps))
	}
	last := snaps[len(snaps)-1]
	if len(last) != 15 {
		t.Fatalf("snapshot columns = %d, want 15", len(last))
	}
	if last[4] != obSession1 || last[8].(uint64) != 2 {
		t.Fatalf("trailing snapshot identity/source_seq = %#v", last)
	}
	bids := last[9].([]float64)
	bidQty := last[10].([]int64)
	if len(bids) != 2 || bids[0] != 100.25 || bids[1] != 100.10 || bidQty[0] != 15 || bidQty[1] != 10 {
		t.Fatalf("aggregated bids = %v / %v", bids, bidQty)
	}
	asks := last[11].([]float64)
	askQty := last[12].([]int64)
	if len(asks) != 0 || len(askQty) != 0 {
		t.Fatalf("asks after source-aware deletion = %v / %v", asks, askQty)
	}
	if last[13] != "one_sided" {
		t.Fatalf("quality = %#v, want one_sided", last[13])
	}
}

func TestOrderbookTrailingSnapshotThrottle(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	opts := obOptions(40 * time.Millisecond)
	opts.FlushEvery = 10 * time.Millisecond
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(2); seq <= 4; seq++ {
		if err := writer.Push(obEvent(obSession1, seq, "TQCB", "BOND1",
			obBid(99, int64(seq), ""))); err != nil {
			t.Fatal(err)
		}
	}
	waitForOb(t, time.Second, "trailing snapshot", func() bool {
		return len(fake.rowsFor(ChOrderbookSnapshotsInsertQuery)) >= 2
	})
	time.Sleep(80 * time.Millisecond)
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) < 2 {
		t.Fatalf("snapshots = %d, want first + trailing", len(snaps))
	}
	// No additional snapshot should be emitted while no new state arrives.
	if len(snaps) > 2 {
		t.Fatalf("snapshots without new updates = %d, want 2", len(snaps))
	}
	last := snaps[len(snaps)-1]
	bidQty := last[10].([]int64)
	if len(bidQty) != 1 || bidQty[0] != 4 {
		t.Fatalf("trailing snapshot lost last state: %v", bidQty)
	}
	if last[8].(uint64) != 4 {
		t.Fatalf("trailing source_seq = %v, want 4", last[8])
	}
}

type obFakeSubscriber struct {
	mu   sync.Mutex
	subs []Subscription
	err  error
}

func (s *obFakeSubscriber) Subscribe(_ context.Context, sub Subscription) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = append(s.subs, sub)
	return s.err
}

func (s *obFakeSubscriber) snapshot() []Subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Subscription, len(s.subs))
	copy(out, s.subs)
	return out
}

func TestOrderbookRecoverGapResubscribeNewSessionSnapshot(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	sub := &obFakeSubscriber{}
	opts := obOptions(time.Hour)
	opts.Symbols = []Symbol{{Board: "TQCB", SecCode: "BOND1"}}
	opts.Resubscribe = func(ctx context.Context, symbols []Symbol) error {
		return sub.Subscribe(ctx, Subscription{Quotes: symbols})
	}
	writer := newOrderbookWriter(opts)

	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obStatus(true, false, obSession2, "")); err != nil {
		t.Fatal(err)
	}
	// Stale frame for the retired session must not recreate a book.
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obBid(98, 100, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession2, 1, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "recovery resubscribe", func() bool {
		return len(sub.snapshot()) >= 1
	})
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	subs := sub.snapshot()
	if len(subs) == 0 || len(subs[0].Quotes) != 1 || subs[0].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "BOND1"}) {
		t.Fatalf("resubscribe = %+v, want TQCB:BOND1", subs)
	}
	if len(subs[0].AllTrades) != 0 || len(subs[0].Quotations) != 0 {
		t.Fatalf("resubscribe mixed feeds: %+v", subs[0])
	}

	gaps := 0
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" {
			gaps++
			if row[4] != obSession1 || row[5].(uint64) != 2 || row[6] != "TQCB" || row[7] != "BOND1" {
				t.Fatalf("gap row = %#v, want old session seq 2 BOND1", row)
			}
			if row[10] != "none" || row[15] != "recover" {
				t.Fatalf("gap row side/reason = %#v", row)
			}
		}
		if row[4] == obSession1 && row[9] != "gap" && row[5].(uint64) == 2 {
			t.Fatalf("retired session accepted stale frame: %#v", row)
		}
	}
	if gaps != 1 {
		t.Fatalf("gap rows = %d, want 1", gaps)
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want old session first + new session first", len(snaps))
	}
	if snaps[0][4] != obSession1 || snaps[1][4] != obSession2 || snaps[1][8].(uint64) != 1 {
		t.Fatalf("snapshot sessions = %v/%v seq %v", snaps[0][4], snaps[1][4], snaps[1][8])
	}
	if snaps[1][9].([]float64)[0] != 99.5 || snaps[1][12].([]int64)[0] != 9 {
		t.Fatalf("new session snapshot state = %#v", snaps[1])
	}
}

func TestOrderbookInapplicableDeletionInvalidatesUntilFullSnapshot(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	sub := &obFakeSubscriber{}
	opts := obOptions(time.Hour)
	opts.Resubscribe = func(ctx context.Context, symbols []Symbol) error {
		return sub.Subscribe(ctx, Subscription{Quotes: symbols})
	}
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obDeleteAsk(101, "MISSING-SOURCE"))); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "resubscribe after inapplicable deletion", func() bool {
		return len(sub.snapshot()) >= 1
	})
	if err := writer.Push(obEvent(obSession1, 3, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}

	subs := sub.snapshot()
	if len(subs) != 1 || len(subs[0].Quotes) != 1 || subs[0].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "BOND1"}) {
		t.Fatalf("resubscribe = %+v", subs)
	}
	gapFound := false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) == 2 {
			if row[9] == "gap" {
				gapFound = true
				if row[15] != "inapplicable_deletion" || row[10] != "none" {
					t.Fatalf("gap reason/side = %#v", row)
				}
			} else {
				t.Fatalf("invalid deletion produced raw delta row: %#v", row)
			}
		}
	}
	if !gapFound {
		t.Fatal("inapplicable deletion did not write gap row")
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial + resnapshot only", len(snaps))
	}
	if snaps[1][8].(uint64) != 3 || snaps[1][9].([]float64)[0] != 99.5 {
		t.Fatalf("resnapshot = %#v", snaps[1])
	}
	// The resnapshot is the first full frame after invalidation.
	var kinds []any
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) == 3 {
			kinds = append(kinds, row[9])
		}
	}
	if len(kinds) != 2 || kinds[0] != "snapshot" || kinds[1] != "snapshot" {
		t.Fatalf("resnapshot raw kinds = %v, want snapshot/snapshot", kinds)
	}
}

func TestOrderbookCrossedEmptyOneSidedAndSourceAggregation(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	push := func(event QuotesEvent) {
		t.Helper()
		if err := writer.Push(event); err != nil {
			t.Fatal(err)
		}
	}
	push(obEvent(obSession1, 1, "TQCB", "EMPTY"))
	push(obEvent(obSession1, 2, "TQCB", "BIDONLY", obBid(100, 3, "")))
	push(obEvent(obSession1, 3, "TQCB", "ASKONLY", obAsk(101, 4, "")))
	push(obEvent(obSession1, 4, "TQCB", "CROSSED", obBid(102, 1, ""), obAsk(101, 1, "")))
	push(obEvent(obSession1, 5, "TQCB", "LOCKED", obBid(101, 1, ""), obAsk(101, 1, "")))
	push(obEvent(obSession1, 6, "TQCB", "MULTI",
		obBid(101, 2, "A"), obBid(101, 3, "B"), obBid(100, 4, "A"),
		obAsk(102, 5, "A"), obAsk(103, 6, "B")))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 6 {
		t.Fatalf("snapshots = %d, want 6", len(snaps))
	}
	byCode := make(map[string][]any, len(snaps))
	for _, row := range snaps {
		byCode[row[6].(string)] = row
	}
	checkQuality := func(code, quality, reasonContains string) {
		t.Helper()
		row := byCode[code]
		if row == nil {
			t.Fatalf("missing snapshot for %s", code)
		}
		if row[13] != quality {
			t.Fatalf("%s quality = %v, want %s", code, row[13], quality)
		}
		if reasonContains != "" && !strings.Contains(fmt.Sprint(row[14]), reasonContains) {
			t.Fatalf("%s reason = %v, want %q", code, row[14], reasonContains)
		}
	}
	checkQuality("EMPTY", "empty", "empty")
	checkQuality("BIDONLY", "one_sided", "ask")
	checkQuality("ASKONLY", "one_sided", "bid")
	checkQuality("CROSSED", "crossed", "bid")
	checkQuality("LOCKED", "crossed", "bid")
	checkQuality("MULTI", "ok", "")
	for _, row := range snaps {
		if len(row[9].([]float64)) != len(row[10].([]int64)) || len(row[11].([]float64)) != len(row[12].([]int64)) {
			t.Fatalf("array length mismatch: %#v", row)
		}
	}
	empty := byCode["EMPTY"]
	if len(empty[9].([]float64)) != 0 || len(empty[11].([]float64)) != 0 {
		t.Fatalf("empty snapshot arrays = %#v", empty)
	}
	multi := byCode["MULTI"]
	bids := multi[9].([]float64)
	bidQty := multi[10].([]int64)
	if len(bids) != 2 || bids[0] != 101 || bids[1] != 100 || bidQty[0] != 5 || bidQty[1] != 4 {
		t.Fatalf("multi-source bid aggregation/sort = %v / %v", bids, bidQty)
	}
	asks := multi[11].([]float64)
	askQty := multi[12].([]int64)
	if len(asks) != 2 || asks[0] != 102 || asks[1] != 103 || askQty[0] != 5 || askQty[1] != 6 {
		t.Fatalf("ask sort = %v / %v", asks, askQty)
	}
}

func TestOrderbookDedupTokenRetryAndBatchErrors(t *testing.T) {
	fake := newObFakeConn()
	fake.failNextSends = 1
	fake.failSendErr = errors.New("transient send failure")
	useObFakeConn(t, fake)

	rows := []orderbookEventRow{{
		SchemaVersion: 1,
		ObservedAt:    time.Unix(100, 0).UTC(),
		RecvTS:        time.Unix(100, 0).UTC(),
		SessionID:     obSession1,
		Seq:           7,
		Board:         "TQCB",
		SecCode:       "BOND1",
		SecID:         10,
		Kind:          orderbookKindSnapshot,
		Side:          OrderbookSideBid,
		Price:         100.5,
		Qty:           5,
		Source:        "MMBR",
	}}
	if err := insertOrderbookEventRows(context.Background(), rows); err != nil {
		t.Fatalf("insert with one retry failed: %v", err)
	}
	tokens := fake.tokensFor(ChOrderbookEventsInsertQuery)
	if len(tokens) != 2 {
		t.Fatalf("insert attempts = %d, want 2 (initial + retry)", len(tokens))
	}
	if tokens[0] == "" || tokens[0] != tokens[1] {
		t.Fatalf("retry tokens = %q / %q, want same non-empty token", tokens[0], tokens[1])
	}
	if got, want := orderbookEventsBatchToken(rows), tokens[0]; got != want {
		t.Fatalf("deterministic token = %q, want %q", got, want)
	}
	// A duplicate delivery of the same batch must reuse the same token.
	if err := insertOrderbookEventRows(context.Background(), rows); err != nil {
		t.Fatal(err)
	}
	tokens = fake.tokensFor(ChOrderbookEventsInsertQuery)
	if len(tokens) != 3 || tokens[2] != tokens[0] {
		t.Fatalf("duplicate batch tokens = %v, want %q reuse", tokens, tokens[0])
	}

	// Send failure after retry is returned, not dropped.
	failing := newObFakeConn()
	failing.failNextSends = 10
	failing.failSendErr = errors.New("server down")
	connect = failing
	err := insertOrderbookEventRows(context.Background(), rows)
	if err == nil || !strings.Contains(err.Error(), "server down") {
		t.Fatalf("persistent send error = %v", err)
	}
	failedTokens := failing.tokensFor(ChOrderbookEventsInsertQuery)
	if len(failedTokens) != 2 || failedTokens[0] != failedTokens[1] || failedTokens[0] == "" {
		t.Fatalf("failed retry tokens = %v", failedTokens)
	}

	// Append failure calls Abort and reports both errors.
	appendConn := newObFakeConn()
	appendConn.appendErr = errors.New("append exploded")
	appendConn.abortErr = errors.New("abort exploded")
	connect = appendConn
	err = insertOrderbookEventRows(context.Background(), rows)
	if err == nil || !strings.Contains(err.Error(), "append exploded") || !strings.Contains(err.Error(), "abort exploded") {
		t.Fatalf("append/abort error = %v", err)
	}
	batches := appendConn.batchesFor(ChOrderbookEventsInsertQuery)
	if len(batches) != 1 || !batches[0].aborted {
		t.Fatalf("append failure batch state: %+v", batches)
	}

	snapRows := []orderbookSnapshotRow{{
		SchemaVersion: 1,
		ObservedAt:    time.Unix(100, 0).UTC(),
		RecvTS:        time.Unix(100, 0).UTC(),
		SessionID:     obSession1,
		Board:         "TQCB",
		SecCode:       "BOND1",
		SecID:         10,
		SourceSeq:     7,
		BidPx:         []float64{100.5},
		BidQty:        []int64{5},
		Quality:       "one_sided",
		Reason:        "missing_ask",
	}}
	connect = newObFakeConn()
	if err := insertOrderbookSnapshotRows(context.Background(), snapRows); err != nil {
		t.Fatal(err)
	}
	if got := orderbookSnapshotsBatchToken(snapRows); got == "" || got != orderbookDedupTokenFromContext(contextWithOrderbookDedupToken(context.Background(), got)) {
		t.Fatalf("snapshot token = %q", got)
	}
}

func TestOrderbookCloseFlushesQueuedEventsAndTrailingSnapshots(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	opts := obOptions(time.Hour)
	opts.BatchSize = 3
	writer := newOrderbookWriter(opts)
	writer.SetSymbols([]Symbol{{Board: "TQCB", SecCode: "BOND1"}})
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	for seq := uint64(2); seq <= 6; seq++ {
		if err := writer.Push(obEvent(obSession1, seq, "TQCB", "BOND1",
			obBid(99, int64(seq), ""))); err != nil {
			t.Fatal(err)
		}
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	rows := fake.rowsFor(ChOrderbookEventsInsertQuery)
	seen := make(map[uint64]bool)
	for _, row := range rows {
		if row[4] == obSession1 {
			seen[row[5].(uint64)] = true
		}
	}
	for seq := uint64(1); seq <= 6; seq++ {
		if !seen[seq] {
			t.Fatalf("queued seq %d not flushed on Close; seen=%v", seq, seen)
		}
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots after Close = %d, want first + trailing", len(snaps))
	}
	if snaps[1][10].([]int64)[0] != 6 {
		t.Fatalf("trailing snapshot state on Close = %#v", snaps[1])
	}
	if len(fake.batchesFor(ChOrderbookEventsInsertQuery)) < 2 {
		t.Fatalf("batch size 3 did not split event batches: %d", len(fake.batchesFor(ChOrderbookEventsInsertQuery)))
	}
}

func TestOrderbookCloseIsBounded(t *testing.T) {
	fake := newObFakeConn()
	fake.blockSend = true
	useObFakeConn(t, fake)
	opts := obOptions(time.Hour)
	opts.InsertTimeout = 5 * time.Second
	opts.CloseTimeout = 80 * time.Millisecond
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	start := time.Now()
	err := writer.Close()
	elapsed := time.Since(start)
	if err == nil {
		t.Fatal("Close must report timeout when flush cannot complete")
	}
	if elapsed > time.Second {
		t.Fatalf("Close took %s, want bounded", elapsed)
	}
	close(fake.blockCh)
}

func TestOrderbookFailedInsertFailsWriter(t *testing.T) {
	fake := newObFakeConn()
	fake.failNextSends = 100
	fake.failSendErr = errors.New("insert rejected")
	useObFakeConn(t, fake)
	fatal := make(chan error, 1)
	opts := obOptions(time.Hour)
	opts.BatchSize = 1
	opts.OnFatal = func(err error) {
		select {
		case fatal <- err:
		default:
		}
	}
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-fatal:
		if err == nil || !strings.Contains(err.Error(), "insert rejected") {
			t.Fatalf("fatal error = %v", err)
		}
	case <-time.After(time.Second):
		t.Fatal("failed insert did not call OnFatal")
	}
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1", obBid(99, 2, ""))); err == nil {
		t.Fatal("push after fatal insert must return error")
	}
	if err := writer.Close(); err == nil || !strings.Contains(err.Error(), "insert rejected") {
		t.Fatalf("Close error = %v, want insert failure", err)
	}
}

func TestOrderbookSeqGapInvalidatesAndResubscribes(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	sub := &obFakeSubscriber{}
	var mu sync.Mutex
	var resubSymbols []Symbol
	opts := obOptions(time.Hour)
	opts.Symbols = []Symbol{{Board: "TQCB", SecCode: "BOND1"}}
	opts.Resubscribe = func(ctx context.Context, symbols []Symbol) error {
		mu.Lock()
		resubSymbols = append(resubSymbols, symbols...)
		mu.Unlock()
		return sub.Subscribe(ctx, Subscription{Quotes: symbols})
	}
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	// Lose seq 2 and receive seq 3. The frame must not be applied as a delta
	// or as a valid snapshot; a gap is written and resubscribe requested.
	if err := writer.Push(obEvent(obSession1, 3, "TQCB", "BOND1",
		obBid(98, 100, ""))); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "seq gap resubscribe", func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(resubSymbols) >= 1
	})
	// Next full frame after resubscribe is accepted as snapshot.
	if err := writer.Push(obEvent(obSession1, 4, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	eventRows := fake.rowsFor(ChOrderbookEventsInsertQuery)
	gapFound := false
	for _, row := range eventRows {
		if row[5].(uint64) == 3 {
			t.Fatalf("gap event frame was written as raw row: %#v", row)
		}
		if row[9] == "gap" {
			gapFound = true
			if row[4] != obSession1 || row[5].(uint64) != 2 || row[6] != "TQCB" || row[7] != "BOND1" || row[15] != "seq_gap" {
				t.Fatalf("seq gap row = %#v", row)
			}
		}
	}
	if !gapFound {
		t.Fatal("seq gap row missing")
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial + post-resubscribe snapshot", len(snaps))
	}
	if snaps[1][8].(uint64) != 4 || snaps[1][9].([]float64)[0] != 99.5 {
		t.Fatalf("post-gap snapshot = %#v", snaps[1])
	}
}

func TestOrderbookLegacyQuotesCompatibleAndNewPathNoClamp(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "100")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dispatcher := newEventDispatcher(ctx, exportConfig{
		OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}},
	}, nil, nil)
	dispatcher.SetOrderbookSymbols([]Symbol{{Board: "TQCB", SecCode: "BOND1"}})
	event := obEvent(obSession1, 1, "TQCB", "BOND1",
		QuoteLevel{Price: 123.456789, Source: "MMBR", Yield: 350, YieldValid: true, Buy: 100000},
		QuoteLevel{Price: 100.10, Source: "", Sell: 7},
	)
	if err := dispatcher.Handle(event); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "legacy quote rows", func() bool {
		return len(fake.rowsFor(ChQuotesInsert)) == 2
	})
	if err := dispatcher.Close(); err != nil {
		t.Fatal(err)
	}
	legacy := fake.rowsFor(ChQuotesInsert)
	if len(legacy) != 2 {
		t.Fatalf("legacy transaq_quotes rows = %d, want 2", len(legacy))
	}
	if legacy[0][6] != int8(127) || legacy[0][7] != int16(32767) {
		t.Fatalf("legacy clamping changed: %#v", legacy[0])
	}
	orderbookRows := fake.rowsFor(ChOrderbookEventsInsertQuery)
	if len(orderbookRows) != 2 {
		t.Fatalf("orderbook raw rows = %d, want 2", len(orderbookRows))
	}
	if orderbookRows[0][11].(float64) != 123.456789 || orderbookRows[0][12].(int64) != 100000 {
		t.Fatalf("new path clamped price/qty: %#v", orderbookRows[0])
	}
	if orderbookRows[0][14] == nil || orderbookRows[0][14].(int32) != 350 {
		t.Fatalf("new path yield = %#v, want present 350", orderbookRows[0][14])
	}
	if orderbookRows[1][14] != nil {
		t.Fatalf("new path absent yield = %#v, want NULL", orderbookRows[1][14])
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 {
		t.Fatalf("orderbook snapshot rows = %d, want 1", len(snaps))
	}
}

func TestEventDispatcherOrderbookRecoverWiresResubscribe(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	sub := &obFakeSubscriber{}
	t.Setenv(EnvOrderbookBatchSize, "100")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
	dispatcher := newEventDispatcher(ctx, cfg, sub, nil)
	dispatcher.SetOrderbookSymbols([]Symbol{{Board: "TQCB", SecCode: "BOND1"}})
	if err := dispatcher.Handle(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Handle(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Handle(obStatus(true, false, obSession2, "")); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "dispatcher resubscribe", func() bool {
		return len(sub.snapshot()) >= 1
	})
	if err := dispatcher.Close(); err != nil {
		t.Fatal(err)
	}
	subs := sub.snapshot()
	if len(subs) == 0 || len(subs[0].Quotes) != 1 || subs[0].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "BOND1"}) {
		t.Fatalf("dispatcher resubscribe = %+v", subs)
	}
	gapRows := 0
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" {
			gapRows++
		}
	}
	if gapRows != 1 {
		t.Fatalf("gap rows = %d, want 1", gapRows)
	}
}

func TestOrderbookSessionFailedWritesGap(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	writer.SessionFailed("session_error")
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	gaps := 0
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" && row[15] == "session_error" && row[4] == obSession1 && row[5].(uint64) == 2 {
			gaps++
		}
	}
	if gaps != 1 {
		t.Fatalf("session_error gap rows = %d, want 1", gaps)
	}
}

func TestOrderbookDeletionWithoutPriceInvalidates(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	sub := &obFakeSubscriber{}
	opts := obOptions(time.Hour)
	opts.Resubscribe = func(ctx context.Context, symbols []Symbol) error {
		return sub.Subscribe(ctx, Subscription{Quotes: symbols})
	}
	writer := newOrderbookWriter(opts)
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		QuoteLevel{Price: 0, Source: "", Buy: -1})); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "resubscribe after deletion without price", func() bool {
		return len(sub.snapshot()) >= 1
	})
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	gapFound := false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) == 2 {
			if row[9] != "gap" || row[15] != "deletion_price_missing" {
				t.Fatalf("deletion without price row = %#v", row)
			}
			gapFound = true
		}
	}
	if !gapFound {
		t.Fatal("deletion without price did not write gap row")
	}
	if snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery); len(snaps) != 1 {
		t.Fatalf("snapshots = %d, want only initial snapshot", len(snaps))
	}
}

func TestOrderbookSnapshotRejectsDeletionMarker(t *testing.T) {
	book := newOrderbook()
	err := book.applySnapshot([]QuoteLevel{obDeleteBid(99, "")})
	if err == nil || orderbookInvalidReason(err) != OrderbookReasonInapplicableDeletion {
		t.Fatalf("snapshot deletion marker error = %v", err)
	}
	if len(book.bids) != 0 || len(book.asks) != 0 {
		t.Fatalf("invalid snapshot mutated book: %+v", book)
	}
}

type obFailingSession struct{}

func (s *obFailingSession) Run(ctx context.Context, handler func(Event) error) error {
	if err := handler(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func (s *obFailingSession) Close() error { return nil }

func TestRunExporterSessionOrderbookInsertErrorFailsSession(t *testing.T) {
	fake := newObFakeConn()
	fake.failNextSends = 100
	fake.failSendErr = errors.New("clickhouse insert failed")
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "1")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := runExporterSession(ctx, &obFailingSession{}, exportConfig{})
	if err == nil || !strings.Contains(err.Error(), "clickhouse insert failed") {
		t.Fatalf("session error = %v, want orderbook insert failure", err)
	}
}

func TestOrderbookPushAfterCloseReturnsError(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1", obBid(99, 1, ""))); !errors.Is(err, errOrderbookWriterClosed) {
		t.Fatalf("Push after Close = %v, want closed error", err)
	}
}

func TestOrderbookSourceIdentityUpdateDeleteAndAggregation(t *testing.T) {
	book := newOrderbook()
	if err := book.applySnapshot([]QuoteLevel{
		obBid(100, 5, "A"), obBid(100, 7, "B"), obAsk(101, 3, "A"),
	}); err != nil {
		t.Fatal(err)
	}
	bidPx, bidQty, askPx, askQty, quality, reason := book.snapshotArrays()
	if len(bidPx) != 1 || bidPx[0] != 100 || bidQty[0] != 12 || quality != "ok" || reason != "" {
		t.Fatalf("aggregated snapshot = %v %v %v %v %q %q", bidPx, bidQty, askPx, askQty, quality, reason)
	}
	if err := book.applyDelta([]QuoteLevel{obDeleteBid(100, "A")}); err != nil {
		t.Fatal(err)
	}
	_, bidQty, _, _, quality, _ = book.snapshotArrays()
	if len(bidQty) != 1 || bidQty[0] != 7 || quality != "ok" {
		t.Fatalf("after source A delete qty=%v quality=%s", bidQty, quality)
	}
	if err := book.applyDelta([]QuoteLevel{obDeleteBid(100, "B")}); err != nil {
		t.Fatal(err)
	}
	_, _, _, _, quality, reason = book.snapshotArrays()
	if quality != "one_sided" || reason != "missing_bid" {
		t.Fatalf("after both bid sources deleted quality=%s reason=%s", quality, reason)
	}
	if err := book.applyDelta([]QuoteLevel{obDeleteBid(100, "A")}); err == nil ||
		orderbookInvalidReason(err) != OrderbookReasonInapplicableDeletion {
		t.Fatalf("repeated source deletion error = %v", err)
	}
}
