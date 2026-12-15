package main

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"sort"
	"time"

	clickhouse "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

const (
	ChOrderbookEventsInsertQuery    = "INSERT INTO transaq_orderbook_events"
	ChOrderbookSnapshotsInsertQuery = "INSERT INTO transaq_orderbook_snapshots"

	orderbookInsertAttempts = 2
)

type orderbookEventRow struct {
	SchemaVersion uint8
	ObservedAt    time.Time
	RecvTS        time.Time
	IngestedAt    time.Time
	SessionID     string
	Seq           uint64
	Board         string
	SecCode       string
	SecID         int
	Kind          string
	Side          string
	Price         float64
	Qty           int64
	Source        string
	Yield         *int32
	Reason        string
}

type orderbookSnapshotRow struct {
	SchemaVersion uint8
	ObservedAt    time.Time
	RecvTS        time.Time
	IngestedAt    time.Time
	SessionID     string
	Board         string
	SecCode       string
	SecID         int
	SourceSeq     uint64
	BidPx         []float64
	BidQty        []int64
	AskPx         []float64
	AskQty        []int64
	Quality       string
	Reason        string
}

type orderbookDedupTokenKey struct{}

// contextWithOrderbookDedupToken attaches the deterministic
// insert_deduplication_token to the ClickHouse query and keeps an inspectable
// copy for tests and diagnostics.
func contextWithOrderbookDedupToken(ctx context.Context, token string) context.Context {
	ctx = context.WithValue(ctx, orderbookDedupTokenKey{}, token)
	return clickhouse.Context(ctx, clickhouse.WithSettings(clickhouse.Settings{
		"insert_deduplication_token": token,
	}))
}

func orderbookDedupTokenFromContext(ctx context.Context) string {
	token, _ := ctx.Value(orderbookDedupTokenKey{}).(string)
	return token
}

func writeTokenString(w io.Writer, value string) {
	var length [8]byte
	binary.LittleEndian.PutUint64(length[:], uint64(len(value)))
	_, _ = w.Write(length[:])
	_, _ = io.WriteString(w, value)
}

func writeTokenInt64(w io.Writer, value int64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], uint64(value))
	_, _ = w.Write(buf[:])
}

func writeTokenUint64(w io.Writer, value uint64) {
	var buf [8]byte
	binary.LittleEndian.PutUint64(buf[:], value)
	_, _ = w.Write(buf[:])
}

func writeTokenFloat64(w io.Writer, value float64) {
	writeTokenUint64(w, math.Float64bits(value))
}

// orderbookEventsBatchToken derives a deterministic deduplication token from
// the session_id/seq range and the batch content (so two batches never share a
// token even if an oversized event is split across batch boundaries).
func orderbookEventsBatchToken(rows []orderbookEventRow) string {
	if len(rows) == 0 {
		return ""
	}
	type seqRange struct {
		min, max uint64
	}
	ranges := make(map[string]seqRange)
	hash := sha256.New()
	for _, row := range rows {
		r, ok := ranges[row.SessionID]
		if !ok {
			r = seqRange{min: row.Seq, max: row.Seq}
		} else {
			if row.Seq < r.min {
				r.min = row.Seq
			}
			if row.Seq > r.max {
				r.max = row.Seq
			}
		}
		ranges[row.SessionID] = r
		writeTokenString(hash, row.SessionID)
		writeTokenUint64(hash, row.Seq)
		writeTokenString(hash, row.Board)
		writeTokenString(hash, row.SecCode)
		writeTokenInt64(hash, int64(row.SecID))
		writeTokenString(hash, row.Kind)
		writeTokenString(hash, row.Side)
		writeTokenFloat64(hash, row.Price)
		writeTokenInt64(hash, row.Qty)
		writeTokenString(hash, row.Source)
		writeTokenString(hash, row.Reason)
		if row.Yield == nil {
			writeTokenUint64(hash, 0)
		} else {
			writeTokenUint64(hash, 1)
			writeTokenInt64(hash, int64(*row.Yield))
		}
	}
	sessions := make([]string, 0, len(ranges))
	for session := range ranges {
		sessions = append(sessions, session)
	}
	sort.Strings(sessions)
	prefix := ""
	for i, session := range sessions {
		if i > 0 {
			prefix += "|"
		}
		r := ranges[session]
		prefix += fmt.Sprintf("%s:%d-%d", session, r.min, r.max)
	}
	sum := hash.Sum(nil)
	return fmt.Sprintf("orderbook_events:%s:%s", prefix, hex.EncodeToString(sum[:8]))
}

func orderbookSnapshotsBatchToken(rows []orderbookSnapshotRow) string {
	if len(rows) == 0 {
		return ""
	}
	type seqRange struct {
		min, max uint64
	}
	ranges := make(map[string]seqRange)
	hash := sha256.New()
	for _, row := range rows {
		r, ok := ranges[row.SessionID]
		if !ok {
			r = seqRange{min: row.SourceSeq, max: row.SourceSeq}
		} else {
			if row.SourceSeq < r.min {
				r.min = row.SourceSeq
			}
			if row.SourceSeq > r.max {
				r.max = row.SourceSeq
			}
		}
		ranges[row.SessionID] = r
		writeTokenString(hash, row.SessionID)
		writeTokenUint64(hash, row.SourceSeq)
		writeTokenString(hash, row.Board)
		writeTokenString(hash, row.SecCode)
		writeTokenInt64(hash, int64(row.SecID))
		writeTokenString(hash, row.Quality)
		writeTokenString(hash, row.Reason)
		for _, values := range [][]float64{row.BidPx, row.AskPx} {
			writeTokenUint64(hash, uint64(len(values)))
			for _, value := range values {
				writeTokenFloat64(hash, value)
			}
		}
		for _, values := range [][]int64{row.BidQty, row.AskQty} {
			writeTokenUint64(hash, uint64(len(values)))
			for _, value := range values {
				writeTokenInt64(hash, value)
			}
		}
	}
	sessions := make([]string, 0, len(ranges))
	for session := range ranges {
		sessions = append(sessions, session)
	}
	sort.Strings(sessions)
	prefix := ""
	for i, session := range sessions {
		if i > 0 {
			prefix += "|"
		}
		r := ranges[session]
		prefix += fmt.Sprintf("%s:%d-%d", session, r.min, r.max)
	}
	sum := hash.Sum(nil)
	return fmt.Sprintf("orderbook_snapshots:%s:%s", prefix, hex.EncodeToString(sum[:8]))
}

func orderbookSecID(value int) uint16 {
	switch {
	case value < 0:
		return 0
	case value > math.MaxUint16:
		return math.MaxUint16
	default:
		return uint16(value)
	}
}

func nullableYield(yield *int32) any {
	if yield == nil {
		return nil
	}
	return *yield
}

func eventRowArgs(row orderbookEventRow, ingestedAt, fallback time.Time) []any {
	observed := row.ObservedAt
	if observed.IsZero() {
		observed = fallback
	}
	recv := row.RecvTS
	if recv.IsZero() {
		recv = observed
	}
	if !row.IngestedAt.IsZero() {
		ingestedAt = row.IngestedAt
	}
	schemaVersion := row.SchemaVersion
	if schemaVersion == 0 {
		schemaVersion = orderbookSchemaVersion
	}
	return []any{
		schemaVersion,
		observed.UTC().Truncate(time.Millisecond),
		recv.UTC().Truncate(time.Microsecond),
		ingestedAt.UTC().Truncate(time.Microsecond),
		row.SessionID,
		row.Seq,
		row.Board,
		row.SecCode,
		orderbookSecID(row.SecID),
		row.Kind,
		row.Side,
		row.Price,
		row.Qty,
		row.Source,
		nullableYield(row.Yield),
		row.Reason,
	}
}

func snapshotRowArgs(row orderbookSnapshotRow, ingestedAt, fallback time.Time) []any {
	observed := row.ObservedAt
	if observed.IsZero() {
		observed = fallback
	}
	recv := row.RecvTS
	if recv.IsZero() {
		recv = observed
	}
	if !row.IngestedAt.IsZero() {
		ingestedAt = row.IngestedAt
	}
	schemaVersion := row.SchemaVersion
	if schemaVersion == 0 {
		schemaVersion = orderbookSchemaVersion
	}
	bidPx := row.BidPx
	if bidPx == nil {
		bidPx = []float64{}
	}
	bidQty := row.BidQty
	if bidQty == nil {
		bidQty = []int64{}
	}
	askPx := row.AskPx
	if askPx == nil {
		askPx = []float64{}
	}
	askQty := row.AskQty
	if askQty == nil {
		askQty = []int64{}
	}
	return []any{
		schemaVersion,
		observed.UTC().Truncate(time.Millisecond),
		recv.UTC().Truncate(time.Microsecond),
		ingestedAt.UTC().Truncate(time.Microsecond),
		row.SessionID,
		row.Board,
		row.SecCode,
		orderbookSecID(row.SecID),
		row.SourceSeq,
		bidPx,
		bidQty,
		askPx,
		askQty,
		row.Quality,
		row.Reason,
	}
}

func insertOrderbookBatch(ctx context.Context, query, token string, appendRows func(driver.Batch) error) error {
	if token == "" {
		return errors.New("orderbook insert: empty deduplication token")
	}
	tokenCtx := contextWithOrderbookDedupToken(ctx, token)
	var lastErr error
	for attempt := 0; attempt < orderbookInsertAttempts; attempt++ {
		batch, err := connect.PrepareBatch(tokenCtx, query)
		if err != nil {
			return fmt.Errorf("prepare %s batch: %w", query, err)
		}
		if err := appendRows(batch); err != nil {
			abortErr := batch.Abort()
			if abortErr != nil && !errors.Is(abortErr, clickhouse.ErrBatchAlreadySent) {
				return errors.Join(err, fmt.Errorf("abort %s batch: %w", query, abortErr))
			}
			return fmt.Errorf("append %s batch: %w", query, err)
		}
		sendErr := batch.Send()
		if sendErr == nil {
			return nil
		}
		abortErr := batch.Abort()
		if abortErr != nil && !errors.Is(abortErr, clickhouse.ErrBatchAlreadySent) {
			sendErr = errors.Join(sendErr, fmt.Errorf("abort %s batch: %w", query, abortErr))
		}
		lastErr = fmt.Errorf("send %s batch: %w", query, sendErr)
		if ctx.Err() != nil {
			break
		}
	}
	if lastErr == nil {
		lastErr = fmt.Errorf("send %s batch: %w", query, ctx.Err())
	}
	return lastErr
}

func insertOrderbookEventRows(ctx context.Context, rows []orderbookEventRow) error {
	if len(rows) == 0 {
		return nil
	}
	token := orderbookEventsBatchToken(rows)
	now := time.Now().UTC()
	return insertOrderbookBatch(ctx, ChOrderbookEventsInsertQuery, token, func(batch driver.Batch) error {
		for i, row := range rows {
			if err := batch.Append(eventRowArgs(row, now, now)...); err != nil {
				return fmt.Errorf("row %d %s:%s seq=%d: %w", i, row.Board, row.SecCode, row.Seq, err)
			}
		}
		return nil
	})
}

func insertOrderbookSnapshotRows(ctx context.Context, rows []orderbookSnapshotRow) error {
	if len(rows) == 0 {
		return nil
	}
	token := orderbookSnapshotsBatchToken(rows)
	now := time.Now().UTC()
	return insertOrderbookBatch(ctx, ChOrderbookSnapshotsInsertQuery, token, func(batch driver.Batch) error {
		for i, row := range rows {
			if err := batch.Append(snapshotRowArgs(row, now, now)...); err != nil {
				return fmt.Errorf("row %d %s:%s source_seq=%d: %w", i, row.Board, row.SecCode, row.SourceSeq, err)
			}
		}
		return nil
	})
}
