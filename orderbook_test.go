package main

import (
	"context"
	"errors"
	"fmt"
	"math"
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

func waitObWriterFatal(t *testing.T, writer *orderbookWriter) error {
	t.Helper()
	waitForOb(t, time.Second, "orderbook writer fatal", func() bool {
		return writer.Err() != nil
	})
	return writer.Err()
}

func obReconnectCatalog() Catalog {
	return Catalog{Securities: []Security{{
		SecID: 10, Active: true, SecCode: "BOND1", Board: "TQCB", SecType: "BOND",
	}}}
}

type obReconnectSession struct {
	catalog Catalog
	mu      sync.Mutex
	subs    []Subscription
	events  []Event
	runErr  error
	wait    bool
}

func (s *obReconnectSession) Catalog() Catalog { return s.catalog }

func (s *obReconnectSession) Subscribe(_ context.Context, sub Subscription) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.subs = append(s.subs, sub)
	return nil
}

func (s *obReconnectSession) subscriptions() []Subscription {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]Subscription, len(s.subs))
	copy(out, s.subs)
	return out
}

func (s *obReconnectSession) Run(ctx context.Context, handler func(Event) error) error {
	for _, event := range s.events {
		if err := handler(event); err != nil {
			return err
		}
	}
	if s.runErr != nil {
		return s.runErr
	}
	if s.wait {
		<-ctx.Done()
	}
	return nil
}

func (s *obReconnectSession) Close() error { return nil }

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
		{orderbookEventsDDL, "SETTINGS non_replicated_deduplication_window = 1000, ttl_only_drop_parts = 1"},
		{orderbookEventsDDL, "observed_at DateTime64(3,'UTC') CODEC(DoubleDelta, ZSTD(1))"},
		{orderbookEventsDDL, "seq UInt64 CODEC(Delta, ZSTD(1))"},
		{orderbookEventsDDL, "qty Int64 CODEC(T64, ZSTD(1))"},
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
		{orderbookSnapshotsDDL, "SETTINGS non_replicated_deduplication_window = 1000, ttl_only_drop_parts = 1"},
		{orderbookSnapshotsDDL, "source_seq UInt64 CODEC(Delta, ZSTD(1))"},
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
	if settings.BatchSize != 5000 || settings.FlushEvery != time.Second || settings.SnapshotEvery != time.Second {
		t.Fatalf("default orderbook settings = %+v", settings)
	}
	t.Setenv(EnvOrderbookBatchSize, "17")
	t.Setenv(EnvOrderbookFlushMS, "25")
	t.Setenv(EnvOrderbookSnapshotMS, "75")
	settings = orderbookSettingsFromEnv()
	if settings.BatchSize != 17 || settings.FlushEvery != 25*time.Millisecond || settings.SnapshotEvery != 75*time.Millisecond {
		t.Fatalf("custom orderbook settings = %+v", settings)
	}

	t.Setenv(EnvOrderbookInvalidThreshold, "")
	t.Setenv(EnvOrderbookInvalidWindowMS, "")
	storm := orderbookStormSettingsFromEnv()
	if storm.Threshold != 5 || storm.Window != time.Minute {
		t.Fatalf("default storm settings = %+v", storm)
	}
	t.Setenv(EnvOrderbookInvalidThreshold, "3")
	t.Setenv(EnvOrderbookInvalidWindowMS, "250")
	storm = orderbookStormSettingsFromEnv()
	if storm.Threshold != 3 || storm.Window != 250*time.Millisecond {
		t.Fatalf("custom storm settings = %+v", storm)
	}
	// Invalid values are handled explicitly: warn + default, never zero/disabled.
	t.Setenv(EnvOrderbookInvalidThreshold, "bad")
	t.Setenv(EnvOrderbookInvalidWindowMS, "-5")
	storm = orderbookStormSettingsFromEnv()
	if storm.Threshold != 5 || storm.Window != time.Minute {
		t.Fatalf("invalid storm settings = %+v, want defaults", storm)
	}
}
func TestOrderbookSnapshotDeltaDeletionSourceAndYieldPresence(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))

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

func TestOrderbookRecoverGapsAndEscalatesToSupervisedReconnect(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("recover fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Push(obEvent(obSession2, 1, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err == nil {
		t.Fatal("writer must not accept a new session frame after recover escalation")
	}
	if err := writer.Close(); err == nil || !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("Close error = %v, want resnapshot required", err)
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
		if row[4] == obSession2 {
			t.Fatalf("new session frame was accepted on the old live writer: %#v", row)
		}
	}
	if gaps != 1 {
		t.Fatalf("gap rows = %d, want 1", gaps)
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 || snaps[0][4] != obSession1 || snaps[0][8].(uint64) != 1 {
		t.Fatalf("snapshots = %#v, want only old session initial snapshot", snaps)
	}
}

func TestOrderbookStatusErrorGapsAndEscalates(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obStatus(false, false, obSession1, "terminal lost")); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("error status fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1", obBid(99, 6, ""))); err == nil {
		t.Fatal("writer must reject frames after terminal status escalation")
	}
	if err := writer.Close(); err == nil || !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("Close error = %v, want resnapshot required", err)
	}
	gapFound := false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[4] == obSession1 && row[5].(uint64) == 2 && row[9] == "gap" {
			if row[15] != "session_error" {
				t.Fatalf("error status gap reason = %#v", row)
			}
			gapFound = true
		}
	}
	if !gapFound {
		t.Fatal("terminal status did not write session_error gap")
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 || snaps[0][4] != obSession1 || snaps[0][8].(uint64) != 1 {
		t.Fatalf("snapshots = %#v, want only initial snapshot", snaps)
	}
}

func TestOrderbookLiveSessionChangeEscalatesWithoutSnapshot(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	// Provider-side rotation on a live writer without a supervised reconnect:
	// the new first frame must not become a snapshot.
	if err := writer.Push(obEvent(obSession2, 1, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err != nil && !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("session change push error = %v", err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("session change fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil {
		t.Fatal("Close must report fatal escalation")
	}
	gapFound, rejectedFound := false, false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[4] == obSession1 && row[9] == "gap" && row[5].(uint64) == 2 && row[15] == "session_changed" {
			gapFound = true
		}
		if row[4] == obSession2 && row[9] != "gap" && row[15] == "session_changed" {
			rejectedFound = true
		}
	}
	if !gapFound || !rejectedFound {
		t.Fatalf("session change gap=%v rejected=%v rows=%#v", gapFound, rejectedFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 || snaps[0][4] != obSession1 || snaps[0][8].(uint64) != 1 {
		t.Fatalf("snapshots = %#v, must not accept new live session frame", snaps)
	}
}
func TestOrderbookRQuotesDeletionOfAbsentLevelIsIdempotent(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	// Live prod ALL pool: an R_QUOTES delta deletes a source-less level that
	// was outside the 20-level initial snapshot (or coalesced add+delete).
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obBid(99, 3, ""), obDeleteBid(100.04, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession1, 3, "TQCB", "BOND1",
		obAsk(101.5, 2, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Close(); err != nil {
		t.Fatalf("Close must tolerate absent source-less deletion: %v", err)
	}
	gapFound, rawDeleteFound := false, false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" {
			gapFound = true
		}
		if row[5].(uint64) == 2 && row[9] == "delta" && row[10] == "bid" &&
			row[11].(float64) == 100.04 && row[12].(int64) == -1 && row[15] == "" {
			rawDeleteFound = true
		}
	}
	if gapFound || !rawDeleteFound {
		t.Fatalf("gap=%v rawDelete=%v rows=%#v", gapFound, rawDeleteFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial + trailing close snapshot: %#v", len(snaps), snaps)
	}
	last := snaps[len(snaps)-1]
	askPx := last[11].([]float64)
	askQty := last[12].([]int64)
	if last[13] != "ok" || len(last[9].([]float64)) != 1 || last[9].([]float64)[0] != 99 ||
		last[10].([]int64)[0] != 3 || len(askPx) != 2 || askPx[1] != 101.5 || askQty[1] != 2 {
		t.Fatalf("final book snapshot = %#v", last)
	}
}

func TestOrderbookInapplicableDeletionEscalatesAndRejectsQueuedDelta(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obBid(98, 2, ""), obBid(97, 3, ""), obBid(96, 4, ""),
		obAsk(101, 1, ""), obAsk(102, 2, ""), obAsk(103, 3, ""), obAsk(104, 4, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obDeleteAsk(101, "MISSING-SOURCE"))); err != nil {
		t.Fatal(err)
	}
	// Typical 2-level delta queued right behind the invalid frame; if the
	// writer had done an in-place resubscribe it would be mistaken for a full
	// snapshot (and produce quality=ok with 2 levels instead of 4+4).
	err := writer.Push(obEvent(obSession1, 3, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, "")))
	if err != nil && !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("queued delta push error = %v", err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("inapplicable deletion fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil {
		t.Fatal("Close must report fatal escalation")
	}

	gapFound, rejectedFound := false, false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) == 3 {
			t.Fatalf("queued delta before new connection was processed: %#v", row)
		}
		if row[5].(uint64) != 2 {
			continue
		}
		if row[9] == "gap" {
			if row[15] != "inapplicable_deletion" || row[10] != "none" {
				t.Fatalf("gap reason/side = %#v", row)
			}
			gapFound = true
			continue
		}
		if row[9] != "delta" || row[15] != "inapplicable_deletion" {
			t.Fatalf("rejected raw row kind/reason = %#v", row)
		}
		if row[10] != "ask" || row[11].(float64) != 101 || row[12].(int64) != -1 || row[13] != "MISSING-SOURCE" {
			t.Fatalf("rejected raw row fields = %#v", row)
		}
		rejectedFound = true
	}
	if !gapFound || !rejectedFound {
		t.Fatalf("gap=%v rejected=%v rows=%#v", gapFound, rejectedFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 {
		t.Fatalf("snapshots = %d, want only initial snapshot; got %#v", len(snaps), snaps)
	}
	initial := snaps[0]
	if initial[8].(uint64) != 1 || initial[13] != "ok" || len(initial[9].([]float64)) != 4 || len(initial[11].([]float64)) != 4 {
		t.Fatalf("initial snapshot = %#v", initial)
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

func TestOrderbookSeqGapEscalatesAndWritesRejectedRaw(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	// Lose seq 2 and receive seq 3. The rejected frame must be preserved as
	// raw with its received seq and must never be applied as a snapshot.
	if err := writer.Push(obEvent(obSession1, 3, "TQCB", "BOND1",
		obBid(98, 100, ""), obAsk(101, 3, ""))); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("seq gap fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Push(obEvent(obSession1, 4, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err == nil {
		t.Fatal("writer must reject frames after seq-gap escalation")
	}
	if err := writer.Close(); err == nil || !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("Close error = %v, want resnapshot required", err)
	}
	gapFound := false
	rejected := 0
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) == 3 {
			if row[9] == "gap" {
				t.Fatalf("received seq 3 must not be represented as a missing gap row: %#v", row)
			}
			if row[9] != "delta" || row[15] != "discarded_seq_gap" {
				t.Fatalf("rejected raw row kind/reason = %#v", row)
			}
			rejected++
			continue
		}
		if row[9] == "gap" {
			reason := fmt.Sprint(row[15])
			if row[4] != obSession1 || row[5].(uint64) != 2 || row[6] != "TQCB" || row[7] != "BOND1" {
				t.Fatalf("seq gap row identity = %#v", row)
			}
			if !strings.Contains(reason, "seq_gap") || !strings.Contains(reason, "expected=2") || !strings.Contains(reason, "got=3") {
				t.Fatalf("seq gap reason = %q, want seq_gap expected=2 got=3", reason)
			}
			gapFound = true
		}
	}
	if !gapFound {
		t.Fatal("seq gap row missing")
	}
	if rejected != 2 {
		t.Fatalf("rejected raw rows for seq 3 = %d, want 2 (both levels preserved)", rejected)
	}
	var sawBid, sawAsk bool
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) != 3 {
			continue
		}
		if row[10] == "bid" && row[11].(float64) == 98 && row[12].(int64) == 100 {
			sawBid = true
		}
		if row[10] == "ask" && row[11].(float64) == 101 && row[12].(int64) == 3 {
			sawAsk = true
		}
	}
	if !sawBid || !sawAsk {
		t.Fatal("rejected seq 3 raw levels were not preserved")
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 || snaps[0][8].(uint64) != 1 || snaps[0][13] != "ok" {
		t.Fatalf("snapshots = %#v, want only initial snapshot (no seq 3 quality=ok)", snaps)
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

func TestEventDispatcherOrderbookDisabledIgnoresQuotesAndStatus(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dispatcher := newEventDispatcher(ctx, exportConfig{}, nil, nil)
	if err := dispatcher.Handle(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Handle(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Close(); err != nil {
		t.Fatalf("disabled L2 dispatcher Close = %v", err)
	}
	if rows := fake.rowsFor(ChOrderbookEventsInsertQuery); len(rows) != 0 {
		t.Fatalf("disabled L2 wrote orderbook events: %#v", rows)
	}
	if rows := fake.rowsFor(ChOrderbookSnapshotsInsertQuery); len(rows) != 0 {
		t.Fatalf("disabled L2 wrote orderbook snapshots: %#v", rows)
	}
}

func TestEventDispatcherOrderbookRecoverEscalatesWithoutResubscribe(t *testing.T) {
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
	if err := dispatcher.Handle(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 1, ""), obAsk(101, 1, ""))); err != nil {
		t.Fatal(err)
	}
	if err := dispatcher.Handle(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	waitForOb(t, time.Second, "dispatcher fatal escalation", func() bool {
		return dispatcher.OrderbookErr() != nil
	})
	if err := dispatcher.Handle(obEvent(obSession2, 1, "TQCB", "BOND1",
		obBid(99.5, 7, ""), obAsk(100.5, 9, ""))); err == nil {
		t.Fatal("dispatcher must reject frames after fatal escalation")
	}
	if err := dispatcher.Close(); err == nil {
		t.Fatal("dispatcher Close must return escalation error")
	}
	if subs := sub.snapshot(); len(subs) != 0 {
		t.Fatalf("in-place resubscribe is forbidden; got %+v", subs)
	}
	gapRows := 0
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" {
			gapRows++
		}
		if row[4] == obSession2 {
			t.Fatalf("new session frame on live writer was written: %#v", row)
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
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("session failure fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil || !errors.Is(err, errOrderbookResnapshotRequired) {
		t.Fatalf("Close error = %v, want resnapshot required", err)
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
func TestOrderbookDeletionWithoutPriceEscalatesAndPreservesRejectedRaw(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	// Partially valid delta: one valid level update and one deletion with a
	// lost price. The whole frame is rejected, but both raw levels must be
	// preserved with a nonempty reason.
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obBid(99, 7, ""),
		QuoteLevel{Price: 0, Source: "", Buy: -1})); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("deletion price missing fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil {
		t.Fatal("Close must report fatal escalation")
	}
	gapFound := false
	rejectedPrices := map[float64]int64{}
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) != 2 {
			continue
		}
		if row[9] == "gap" {
			if row[15] != "deletion_price_missing" {
				t.Fatalf("gap reason = %#v", row)
			}
			gapFound = true
			continue
		}
		if row[9] != "delta" || row[15] != "deletion_price_missing" {
			t.Fatalf("rejected raw row kind/reason = %#v", row)
		}
		if row[10] != "bid" {
			t.Fatalf("rejected raw side = %#v", row)
		}
		rejectedPrices[row[11].(float64)] = row[12].(int64)
	}
	if !gapFound || len(rejectedPrices) != 2 || rejectedPrices[99] != 7 || rejectedPrices[0] != -1 {
		t.Fatalf("gap=%v rejectedPrices=%v rows=%#v", gapFound, rejectedPrices, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	if snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery); len(snaps) != 1 {
		t.Fatalf("snapshots = %d, want only initial snapshot", len(snaps))
	}
}

func TestOrderbookRejectedFrameYieldOverflowUsesNullAndReason(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	overflowYield := int(math.MaxInt32) + 1
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		QuoteLevel{Price: 100, Source: "MMBR", Yield: overflowYield, YieldValid: true, Buy: 5})); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("yield overflow fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil {
		t.Fatal("Close must report fatal escalation")
	}
	rawFound := false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[5].(uint64) != 2 || row[9] == "gap" {
			continue
		}
		if row[9] != "delta" || row[10] != "bid" || row[11].(float64) != 100 || row[12].(int64) != 5 {
			t.Fatalf("rejected raw row fields = %#v", row)
		}
		if row[14] != nil {
			t.Fatalf("unrepresentable yield must be NULL, got %#v", row[14])
		}
		reason := fmt.Sprint(row[15])
		if !strings.Contains(reason, "invalid_level") || !strings.Contains(reason, "yield_overflow") {
			t.Fatalf("rejected raw reason = %q, want invalid_level:yield_overflow", reason)
		}
		rawFound = true
	}
	if !rawFound {
		t.Fatal("rejected yield-overflow raw row missing")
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
	err := runExporterSession(ctx, &obFailingSession{}, exportConfig{
		OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}},
	})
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

func TestOrderbookStormBreakerWindowAndTrip(t *testing.T) {
	base := time.Unix(1000, 0).UTC()
	breaker := newOrderbookStormBreaker(orderbookStormConfig{Threshold: 3, Window: time.Minute})
	symbol := Symbol{Board: "TQCB", SecCode: "BOND1"}
	if err := breaker.record(symbol, base, "first"); err != nil {
		t.Fatal(err)
	}
	if err := breaker.record(symbol, base.Add(10*time.Second), "second"); err != nil {
		t.Fatal(err)
	}
	// Old events decay out of the sliding window.
	if err := breaker.record(symbol, base.Add(70*time.Second), "third-after-window"); err != nil {
		t.Fatalf("expected old invalidations to decay: %v", err)
	}
	if err := breaker.record(symbol, base.Add(80*time.Second), "fourth"); err != nil {
		t.Fatal(err)
	}
	err := breaker.record(symbol, base.Add(90*time.Second), "fifth")
	if err == nil || !errors.Is(err, errOrderbookResnapshotStorm) {
		t.Fatalf("storm breaker error = %v, want resnapshot storm", err)
	}
	if again := breaker.record(symbol, base.Add(200*time.Second), "after"); !errors.Is(again, errOrderbookResnapshotStorm) {
		t.Fatalf("storm breaker must stay tripped: %v", again)
	}
}

func TestOrderbookSupervisedReconnectCycle(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "1000")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	t.Setenv(EnvOrderbookInvalidThreshold, "10")
	t.Setenv(EnvOrderbookInvalidWindowMS, "60000")

	session1 := &obReconnectSession{
		catalog: obReconnectCatalog(),
		wait:    true,
		events: []Event{
			obEvent(obSession1, 1, "TQCB", "BOND1",
				obBid(99, 1, ""), obBid(98, 2, ""), obBid(97, 3, ""), obBid(96, 4, ""),
				obAsk(101, 1, ""), obAsk(102, 2, ""), obAsk(103, 3, ""), obAsk(104, 4, "")),
			obEvent(obSession1, 2, "TQCB", "BOND1", obDeleteAsk(101, "MISSING-SOURCE")),
			obEvent(obSession1, 3, "TQCB", "BOND1", obBid(99.5, 7, ""), obAsk(100.5, 9, "")),
		},
	}
	session2 := &obReconnectSession{
		catalog: obReconnectCatalog(),
		events: []Event{
			obEvent(obSession2, 1, "TQCB", "BOND1",
				obBid(99.5, 7, ""), obBid(99, 2, ""),
				obAsk(100.5, 9, ""), obAsk(101, 2, "")),
		},
	}
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt == 1 {
			return session1, nil
		}
		return session2, nil
	}}
	cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
	err := runExporter(context.Background(), provider, cfg, reconnectConfig{
		RetryMin: time.Millisecond, RetryMax: 2 * time.Millisecond, SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatalf("supervised reconnect failed: %v", err)
	}
	if provider.opens != 2 {
		t.Fatalf("provider opens = %d, want 2 supervised sessions", provider.opens)
	}
	for i, session := range []*obReconnectSession{session1, session2} {
		subs := session.subscriptions()
		if len(subs) != 1 || len(subs[0].Quotes) != 1 || subs[0].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "BOND1"}) {
			t.Fatalf("session %d subscriptions = %+v, want one quotes subscription", i+1, subs)
		}
	}

	gapFound, rejectedFound, queuedFound := false, false, false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[4] == obSession1 && row[5].(uint64) == 3 {
			queuedFound = true
		}
		if row[4] == obSession1 && row[5].(uint64) == 2 {
			if row[9] == "gap" && row[15] == "inapplicable_deletion" {
				gapFound = true
			}
			if row[9] == "delta" && row[15] == "inapplicable_deletion" && row[10] == "ask" && row[12].(int64) == -1 {
				rejectedFound = true
			}
		}
		if row[4] == obSession2 && row[9] != "snapshot" {
			t.Fatalf("new supervised connection first frame must be snapshot: %#v", row)
		}
	}
	if !gapFound || !rejectedFound {
		t.Fatalf("gap=%v rejected=%v rows=%#v", gapFound, rejectedFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	if queuedFound {
		t.Fatalf("delta queued behind invalid frame was processed before supervised reconnect: %#v", fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want old initial + new supervised snapshot: %#v", len(snaps), snaps)
	}
	oldSnap, newSnap := snaps[0], snaps[1]
	if oldSnap[4] != obSession1 || oldSnap[8].(uint64) != 1 || oldSnap[13] != "ok" ||
		len(oldSnap[9].([]float64)) != 4 || len(oldSnap[11].([]float64)) != 4 {
		t.Fatalf("old session snapshot = %#v", oldSnap)
	}
	if newSnap[4] != obSession2 || newSnap[8].(uint64) != 1 || newSnap[13] != "ok" ||
		len(newSnap[9].([]float64)) != 2 || len(newSnap[11].([]float64)) != 2 {
		t.Fatalf("new session snapshot = %#v", newSnap)
	}
	for _, row := range snaps {
		if row[4] == obSession1 && row[8].(uint64) == 3 {
			t.Fatalf("rejected delta produced a snapshot: %#v", row)
		}
	}
}

func TestOrderbookResnapshotStormStopsSupervisor(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "1000")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	t.Setenv(EnvOrderbookInvalidThreshold, "2")
	t.Setenv(EnvOrderbookInvalidWindowMS, "60000")

	makeSession := func(sessionID string) *obReconnectSession {
		return &obReconnectSession{
			catalog: obReconnectCatalog(),
			wait:    true,
			events: []Event{
				obEvent(sessionID, 1, "TQCB", "BOND1",
					obBid(99, 5, ""), obAsk(101, 5, "")),
				obEvent(sessionID, 2, "TQCB", "BOND1", obDeleteAsk(101, "MISSING-SOURCE")),
			},
		}
	}
	session1 := makeSession(obSession1)
	session2 := makeSession(obSession2)
	thirdOpened := false
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		switch attempt {
		case 1:
			return session1, nil
		case 2:
			return session2, nil
		default:
			thirdOpened = true
			return &obReconnectSession{
				catalog: obReconnectCatalog(),
				events:  []Event{obEvent(obSession2, 1, "TQCB", "BOND1", obBid(99, 5, ""), obAsk(101, 5, ""))},
			}, nil
		}
	}}
	cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
	err := runExporter(context.Background(), provider, cfg, reconnectConfig{
		RetryMin: time.Millisecond, RetryMax: 2 * time.Millisecond, SessionStableAfter: time.Hour,
	})
	if err == nil || !errors.Is(err, errOrderbookResnapshotStorm) {
		t.Fatalf("runExporter error = %v, want resnapshot storm", err)
	}
	if provider.opens != 2 || thirdOpened {
		t.Fatalf("provider opens = %d, thirdOpened=%v; storm must stop automatic reconnect", provider.opens, thirdOpened)
	}
	time.Sleep(20 * time.Millisecond)
	if provider.opens != 2 || thirdOpened {
		t.Fatal("supervisor continued reconnecting after storm trip")
	}

	gapReasons := map[string]int{}
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" {
			gapReasons[fmt.Sprint(row[15])]++
		}
	}
	if gapReasons["inapplicable_deletion"] != 1 || gapReasons["resnapshot_storm"] != 1 {
		t.Fatalf("gap reasons = %v, want first cause + resnapshot_storm", gapReasons)
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial snapshot per supervised connection", len(snaps))
	}
	for _, row := range snaps {
		if row[13] != "ok" {
			t.Fatalf("initial supervised snapshot quality = %#v", row)
		}
	}
}

func TestOrderbookSupervisedReconnectAfterSeqGap(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "1000")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	t.Setenv(EnvOrderbookInvalidThreshold, "10")
	t.Setenv(EnvOrderbookInvalidWindowMS, "60000")

	session1 := &obReconnectSession{
		catalog: obReconnectCatalog(),
		wait:    true,
		events: []Event{
			obEvent(obSession1, 1, "TQCB", "BOND1",
				obBid(99, 1, ""), obBid(98, 2, ""),
				obAsk(101, 1, ""), obAsk(102, 2, "")),
			obEvent(obSession1, 3, "TQCB", "BOND1",
				obBid(99.5, 7, ""), obAsk(100.5, 9, "")),
		},
	}
	session2 := &obReconnectSession{
		catalog: obReconnectCatalog(),
		events: []Event{
			obEvent(obSession2, 1, "TQCB", "BOND1",
				obBid(99.5, 7, ""), obAsk(100.5, 9, "")),
		},
	}
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt == 1 {
			return session1, nil
		}
		return session2, nil
	}}
	cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
	err := runExporter(context.Background(), provider, cfg, reconnectConfig{
		RetryMin: time.Millisecond, RetryMax: 2 * time.Millisecond, SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatalf("supervised reconnect after seq gap failed: %v", err)
	}
	if provider.opens != 2 {
		t.Fatalf("provider opens = %d, want 2", provider.opens)
	}
	for i, session := range []*obReconnectSession{session1, session2} {
		subs := session.subscriptions()
		if len(subs) != 1 || len(subs[0].Quotes) != 1 {
			t.Fatalf("session %d subscriptions = %+v", i+1, subs)
		}
	}
	gapFound, rejectedFound := false, false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[4] == obSession1 && row[9] == "gap" && row[5].(uint64) == 2 {
			reason := fmt.Sprint(row[15])
			if strings.Contains(reason, "seq_gap") && strings.Contains(reason, "expected=2") && strings.Contains(reason, "got=3") {
				gapFound = true
			}
		}
		if row[4] == obSession1 && row[5].(uint64) == 3 && row[9] == "delta" && row[15] == "discarded_seq_gap" {
			rejectedFound = true
		}
		if row[4] == obSession2 && row[9] != "snapshot" {
			t.Fatalf("new supervised session frame = %#v, want snapshot", row)
		}
	}
	if !gapFound || !rejectedFound {
		t.Fatalf("gap=%v rejected=%v rows=%#v", gapFound, rejectedFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 || snaps[0][4] != obSession1 || snaps[1][4] != obSession2 || snaps[1][13] != "ok" {
		t.Fatalf("snapshots = %#v, want initial + new supervised snapshot", snaps)
	}
	for _, row := range snaps {
		if row[4] == obSession1 && row[8].(uint64) == 3 {
			t.Fatalf("seq-gap rejected frame produced snapshot: %#v", row)
		}
	}
}

func TestOrderbookRecoverFlushesTrailingBeforeEscalation(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
		obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
		t.Fatal(err)
	}
	// Delta within the snapshot throttle window leaves a dirty trailing state.
	if err := writer.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
		obBid(99, 9, ""))); err != nil {
		t.Fatal(err)
	}
	if err := writer.Push(obStatus(true, true, obSession1, "")); err != nil {
		t.Fatal(err)
	}
	fatal := waitObWriterFatal(t, writer)
	if !errors.Is(fatal, errOrderbookResnapshotRequired) {
		t.Fatalf("recover fatal = %v, want resnapshot required", fatal)
	}
	if err := writer.Close(); err == nil {
		t.Fatal("Close must report fatal escalation")
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial + trailing before stop: %#v", len(snaps), snaps)
	}
	trailing := snaps[1]
	if trailing[8].(uint64) != 2 || trailing[10].([]int64)[0] != 9 || trailing[13] != "ok" {
		t.Fatalf("trailing snapshot before recovery stop = %#v", trailing)
	}
	gapFound := false
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" && row[15] == "recover" && row[5].(uint64) == 3 {
			gapFound = true
		}
	}
	if !gapFound {
		t.Fatal("recover gap seq 3 missing")
	}
}

func TestOrderbookConnectivityFailuresDoNotTripStorm(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	t.Setenv(EnvOrderbookBatchSize, "1000")
	t.Setenv(EnvOrderbookFlushMS, "60000")
	t.Setenv(EnvOrderbookSnapshotMS, "60000")
	t.Setenv(EnvOrderbookInvalidThreshold, "2")
	t.Setenv(EnvOrderbookInvalidWindowMS, "60000")

	const failures = 5
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt <= failures {
			return &obReconnectSession{
				catalog: obReconnectCatalog(),
				runErr:  errors.New("broker unavailable"),
			}, nil
		}
		return &obReconnectSession{
			catalog: obReconnectCatalog(),
			events: []Event{
				obEvent(obSession2, 1, "TQCB", "BOND1",
					obBid(99, 5, ""), obAsk(101, 5, "")),
			},
		}, nil
	}}
	cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
	err := runExporter(context.Background(), provider, cfg, reconnectConfig{
		RetryMin: time.Millisecond, RetryMax: time.Millisecond, SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatalf("clean connectivity failures stopped supervisor: %v", err)
	}
	if provider.opens != failures+1 {
		t.Fatalf("provider opens = %d, want %d (all reconnects + healthy session)", provider.opens, failures+1)
	}
	for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
		if row[9] == "gap" && row[15] == "resnapshot_storm" {
			t.Fatalf("clean connectivity failure produced storm gap: %#v", row)
		}
	}
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 1 || snaps[0][4] != obSession2 || snaps[0][13] != "ok" {
		t.Fatalf("healthy session snapshot = %#v", snaps)
	}
}

func TestOrderbookCleanStatusWithoutBooksDoesNotCountStorm(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	breaker := newOrderbookStormBreaker(orderbookStormConfig{Threshold: 2, Window: time.Minute})
	runWriter := func(name string, push func(*orderbookWriter), allowStorm bool) error {
		t.Helper()
		opts := obOptions(time.Hour)
		opts.OrderbookEnabled = true
		opts.Breaker = breaker
		writer := newOrderbookWriter(opts)
		push(writer)
		fatal := waitObWriterFatal(t, writer)
		closeErr := writer.Close()
		if closeErr == nil {
			t.Fatalf("%s: Close must report escalation error", name)
		} else if errors.Is(closeErr, errOrderbookResnapshotStorm) && !allowStorm {
			t.Fatalf("%s: clean connectivity event tripped storm: %v", name, closeErr)
		} else if !errors.Is(closeErr, errOrderbookResnapshotRequired) && !errors.Is(closeErr, errOrderbookResnapshotStorm) {
			t.Fatalf("%s: Close error = %v, want resnapshot required", name, closeErr)
		}
		return fatal
	}

	// Threshold+1 clean Recover statuses without any book: safe escalation, no storm.
	for i := 0; i < 5; i++ {
		fatal := runWriter("recover-no-books", func(w *orderbookWriter) {
			if err := w.Push(obStatus(true, true, obSession1, "")); err != nil {
				t.Fatal(err)
			}
		}, false)
		if !errors.Is(fatal, errOrderbookResnapshotRequired) || errors.Is(fatal, errOrderbookResnapshotStorm) {
			t.Fatalf("clean recover %d fatal = %v, want resnapshot required without storm", i, fatal)
		}
	}
	// Threshold+1 clean Err/!Connected statuses without any book.
	for i := 0; i < 5; i++ {
		fatal := runWriter("error-no-books", func(w *orderbookWriter) {
			if err := w.Push(obStatus(false, false, obSession1, "broker unavailable")); err != nil {
				t.Fatal(err)
			}
		}, false)
		if !errors.Is(fatal, errOrderbookResnapshotRequired) || errors.Is(fatal, errOrderbookResnapshotStorm) {
			t.Fatalf("clean error status %d fatal = %v, want resnapshot required without storm", i, fatal)
		}
	}
	// Threshold+1 clean SessionFailed calls without any book.
	for i := 0; i < 5; i++ {
		fatal := runWriter("session-failed-no-books", func(w *orderbookWriter) {
			w.SessionFailed(OrderbookReasonSessionError)
		}, false)
		if !errors.Is(fatal, errOrderbookResnapshotRequired) || errors.Is(fatal, errOrderbookResnapshotStorm) {
			t.Fatalf("clean session_failed %d fatal = %v, want resnapshot required without storm", i, fatal)
		}
	}

	// Control: same breaker still trips on real invalidations with affected books.
	first := runWriter("real-invalid-1", func(w *orderbookWriter) {
		if err := w.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
			obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
			t.Fatal(err)
		}
		if err := w.Push(obEvent(obSession1, 2, "TQCB", "BOND1",
			obDeleteAsk(101, "MISSING-SOURCE"))); err != nil {
			t.Fatal(err)
		}
	}, false)
	if !errors.Is(first, errOrderbookResnapshotRequired) || errors.Is(first, errOrderbookResnapshotStorm) {
		t.Fatalf("first real invalidation fatal = %v, want resnapshot required", first)
	}
	second := runWriter("real-invalid-2", func(w *orderbookWriter) {
		if err := w.Push(obEvent(obSession2, 1, "TQCB", "BOND2",
			obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
			t.Fatal(err)
		}
		if err := w.Push(obEvent(obSession2, 2, "TQCB", "BOND2",
			obDeleteAsk(101, "MISSING-SOURCE"))); err != nil {
			t.Fatal(err)
		}
	}, true)
	if !errors.Is(second, errOrderbookResnapshotStorm) {
		t.Fatalf("second real invalidation fatal = %v, want resnapshot storm", second)
	}
}

func TestOrderbookDuplicateAndLateSeqRejectedRawAndGap(t *testing.T) {
	cases := []struct {
		name     string
		seq      uint64
		wantGot  string
		bidQty   int64
		askPrice float64
	}{
		{name: "duplicate", seq: 1, wantGot: "got=1", bidQty: 100, askPrice: 102},
		{name: "late", seq: 0, wantGot: "got=0", bidQty: 77, askPrice: 103},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newObFakeConn()
			useObFakeConn(t, fake)
			writer := newOrderbookWriter(obOptions(time.Hour))
			if err := writer.Push(obEvent(obSession1, 1, "TQCB", "BOND1",
				obBid(99, 5, ""), obAsk(101, 5, ""))); err != nil {
				t.Fatal(err)
			}
			// Duplicate/late frame: seq < expected (2); must never be applied
			// as a delta/snapshot and must escalate to a supervised reconnect.
			if err := writer.Push(obEvent(obSession1, tc.seq, "TQCB", "BOND1",
				obBid(98, tc.bidQty, "MMBR"), obAsk(tc.askPrice, 3, ""))); err != nil {
				t.Fatal(err)
			}
			fatal := waitObWriterFatal(t, writer)
			if !errors.Is(fatal, errOrderbookResnapshotRequired) {
				t.Fatalf("fatal = %v, want resnapshot required", fatal)
			}
			if err := writer.Push(obEvent(obSession1, 4, "TQCB", "BOND1", obBid(99.5, 7, ""))); err == nil {
				t.Fatal("writer must reject frames after duplicate/late seq escalation")
			}
			if err := writer.Close(); err == nil || !errors.Is(err, errOrderbookResnapshotRequired) {
				t.Fatalf("Close error = %v, want resnapshot required", err)
			}

			rows := fake.rowsFor(ChOrderbookEventsInsertQuery)
			gapFound := false
			rejected := 0
			for _, row := range rows {
				if row[4] != obSession1 || row[6] != "TQCB" || row[7] != "BOND1" {
					continue
				}
				if row[9] == "gap" {
					reason := fmt.Sprint(row[15])
					if row[5].(uint64) != 2 || !strings.Contains(reason, "seq_gap") ||
						!strings.Contains(reason, "expected=2") || !strings.Contains(reason, tc.wantGot) {
						t.Fatalf("seq gap row = %#v, want seq=2 seq_gap expected=2 %s", row, tc.wantGot)
					}
					gapFound = true
					continue
				}
				if row[5].(uint64) == tc.seq && row[9] == "delta" && row[15] == "discarded_seq_gap" {
					rejected++
					if row[10] == "bid" && row[11].(float64) == 98 && row[12].(int64) == tc.bidQty {
						continue
					}
					if row[10] == "ask" && row[11].(float64) == tc.askPrice && row[12].(int64) == 3 {
						continue
					}
				}
			}
			if !gapFound {
				t.Fatalf("duplicate/late seq gap row missing: %#v", rows)
			}
			if rejected != 2 {
				t.Fatalf("rejected raw rows for seq %d = %d, want 2 preserved levels: %#v", tc.seq, rejected, rows)
			}
			snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
			if len(snaps) != 1 || snaps[0][8].(uint64) != 1 || snaps[0][13] != "ok" {
				t.Fatalf("snapshots = %#v, want only initial snapshot (rejected frame must not apply)", snaps)
			}
		})
	}
}

func TestOrderbookSupervisedReconnectAfterDuplicateOrLateSeq(t *testing.T) {
	cases := []struct {
		name string
		seq  uint64
		got  string
	}{
		{name: "duplicate", seq: 1, got: "got=1"},
		{name: "late", seq: 0, got: "got=0"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fake := newObFakeConn()
			useObFakeConn(t, fake)
			t.Setenv(EnvOrderbookBatchSize, "1000")
			t.Setenv(EnvOrderbookFlushMS, "60000")
			t.Setenv(EnvOrderbookSnapshotMS, "60000")
			t.Setenv(EnvOrderbookInvalidThreshold, "10")
			t.Setenv(EnvOrderbookInvalidWindowMS, "60000")

			session1 := &obReconnectSession{
				catalog: obReconnectCatalog(),
				wait:    true,
				events: []Event{
					obEvent(obSession1, 1, "TQCB", "BOND1",
						obBid(99, 1, ""), obBid(98, 2, ""),
						obAsk(101, 1, ""), obAsk(102, 2, "")),
					obEvent(obSession1, tc.seq, "TQCB", "BOND1",
						obBid(98.5, 50, "MMBR"), obAsk(102.5, 60, "")),
				},
			}
			session2 := &obReconnectSession{
				catalog: obReconnectCatalog(),
				events: []Event{
					obEvent(obSession2, 1, "TQCB", "BOND1",
						obBid(99.5, 7, ""), obAsk(100.5, 9, "")),
				},
			}
			provider := &fakeProvider{factory: func(attempt int) (Session, error) {
				if attempt == 1 {
					return session1, nil
				}
				return session2, nil
			}}
			cfg := exportConfig{OrderbookSymbols: []Symbol{{Board: "TQCB", SecCode: "BOND1"}}}
			err := runExporter(context.Background(), provider, cfg, reconnectConfig{
				RetryMin: time.Millisecond, RetryMax: 2 * time.Millisecond, SessionStableAfter: time.Hour,
			})
			if err != nil {
				t.Fatalf("supervised reconnect after duplicate/late seq failed: %v", err)
			}
			if provider.opens != 2 {
				t.Fatalf("provider opens = %d, want 2", provider.opens)
			}
			for i, session := range []*obReconnectSession{session1, session2} {
				subs := session.subscriptions()
				if len(subs) != 1 || len(subs[0].Quotes) != 1 {
					t.Fatalf("session %d subscriptions = %+v", i+1, subs)
				}
			}
			gapFound, rejectedFound := false, false
			for _, row := range fake.rowsFor(ChOrderbookEventsInsertQuery) {
				if row[4] == obSession1 && row[9] == "gap" && row[5].(uint64) == 2 {
					reason := fmt.Sprint(row[15])
					if strings.Contains(reason, "seq_gap") && strings.Contains(reason, "expected=2") && strings.Contains(reason, tc.got) {
						gapFound = true
					}
				}
				if row[4] == obSession1 && row[5].(uint64) == tc.seq && row[9] == "delta" && row[15] == "discarded_seq_gap" {
					rejectedFound = true
				}
				if row[4] == obSession2 && row[9] != "snapshot" {
					t.Fatalf("new supervised session frame = %#v, want snapshot", row)
				}
			}
			if !gapFound || !rejectedFound {
				t.Fatalf("gap=%v rejected=%v rows=%#v", gapFound, rejectedFound, fake.rowsFor(ChOrderbookEventsInsertQuery))
			}
			snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
			if len(snaps) != 2 || snaps[0][4] != obSession1 || snaps[1][4] != obSession2 || snaps[1][13] != "ok" {
				t.Fatalf("snapshots = %#v, want initial + new supervised snapshot", snaps)
			}
		})
	}
}

func TestOrderbookApplyDeltaRollsBackOnError(t *testing.T) {
	book := newOrderbook()
	if err := book.applySnapshot([]QuoteLevel{
		obBid(99, 1, ""), obBid(98, 2, "MMBR"), obAsk(101, 3, ""),
	}); err != nil {
		t.Fatal(err)
	}
	before := fmt.Sprint(book.snapshotArrays())
	// Upsert, delete and add precede the failing level: all must be undone.
	err := book.applyDelta([]QuoteLevel{
		obBid(99, 7, ""),
		obDeleteBid(98, "MMBR"),
		obAsk(102, 4, ""),
		obAsk(101, 9, ""),
		obDeleteAsk(103, "AMBOOK"),
	})
	if !errors.Is(err, errOrderbookInapplicableDeletion) {
		t.Fatalf("err = %v, want inapplicable deletion", err)
	}
	if after := fmt.Sprint(book.snapshotArrays()); after != before {
		t.Fatalf("book after rejected delta = %s, want unchanged %s", after, before)
	}
}

func TestOrderbookRejectedDeltaDoesNotLeakIntoTrailingSnapshot(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	writer := newOrderbookWriter(obOptions(time.Hour))
	pushAll := []QuotesEvent{
		obEvent(obSession1, 1, "TQCB", "BOND1", obBid(99, 1, ""), obAsk(101, 1, "")),
		obEvent(obSession1, 2, "TQCB", "BOND1", obBid(99, 2, "")),
		// The book could apply this frame (absent source-less deletion is
		// idempotent), but its raw yield is not representable: the frame is
		// rejected and must not change the trailing snapshot.
		obEvent(obSession1, 3, "TQCB", "BOND1", obBid(99, 5, ""),
			QuoteLevel{Price: 98, Buy: -1, Yield: math.MaxInt32 + 1, YieldValid: true}),
	}
	for _, event := range pushAll {
		if err := writer.Push(event); err != nil {
			t.Fatal(err)
		}
	}
	waitForOb(t, time.Second, "rejected frame escalation", func() bool { return writer.Err() != nil })
	_ = writer.Close()
	snaps := fake.rowsFor(ChOrderbookSnapshotsInsertQuery)
	if len(snaps) != 2 {
		t.Fatalf("snapshots = %d, want initial + trailing before gap: %#v", len(snaps), snaps)
	}
	trailing := snaps[1]
	if qty := trailing[10].([]int64); len(qty) != 1 || qty[0] != 2 || trailing[8].(uint64) != 2 {
		t.Fatalf("trailing snapshot = %#v, want bid qty 2 at source_seq 2", trailing)
	}
}

func TestOrderbookTrailingSnapshotNotStarvedByBusySymbol(t *testing.T) {
	fake := newObFakeConn()
	useObFakeConn(t, fake)
	opts := obOptions(40 * time.Millisecond)
	opts.FlushEvery = 5 * time.Millisecond
	writer := newOrderbookWriter(opts)
	seq := uint64(0)
	push := func(code string, levels ...QuoteLevel) {
		t.Helper()
		seq++
		if err := writer.Push(obEvent(obSession1, seq, "TQCB", code, levels...)); err != nil {
			t.Fatal(err)
		}
	}
	push("QUIET", obBid(99, 1, ""), obAsk(101, 1, ""))
	push("BUSY", obBid(50, 1, ""), obAsk(51, 1, ""))
	push("QUIET", obBid(99, 2, "")) // dirty, then silent
	quietTrailing := func() bool {
		for _, row := range fake.rowsFor(ChOrderbookSnapshotsInsertQuery) {
			if row[6] == "QUIET" && row[8].(uint64) == 3 {
				return true
			}
		}
		return false
	}
	deadline := time.Now().Add(400 * time.Millisecond)
	for !quietTrailing() && time.Now().Before(deadline) {
		push("BUSY", obBid(50, int64(seq), ""))
		time.Sleep(2 * time.Millisecond)
	}
	starved := !quietTrailing()
	if err := writer.Close(); err != nil {
		t.Fatal(err)
	}
	if starved {
		t.Fatal("trailing snapshot of a quiet book was starved by a busy symbol")
	}
}

func TestOrderbookTrailingGranularity(t *testing.T) {
	for _, tc := range []struct{ every, want time.Duration }{
		{time.Millisecond, time.Millisecond},
		{40 * time.Millisecond, 4 * time.Millisecond},
		{time.Second, 100 * time.Millisecond},
		{time.Minute, 100 * time.Millisecond},
	} {
		if got := trailingGranularity(tc.every); got != tc.want {
			t.Fatalf("trailingGranularity(%s) = %s, want %s", tc.every, got, tc.want)
		}
	}
}

func TestEventDispatcherOrderbookDisabledHasNoWriter(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	dispatcher := newEventDispatcher(ctx, exportConfig{}, nil, nil)
	defer dispatcher.Close()
	if dispatcher.orderbook != nil {
		t.Fatal("orderbook writer must not run when L2 is disabled")
	}
}
