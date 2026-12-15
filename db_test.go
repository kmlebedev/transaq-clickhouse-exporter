package main

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2"
	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/kmlebedev/txmlconnector/client/commands"
)

type recordingConn struct {
	driver.Conn
	mu        sync.Mutex
	query     string
	queries   []string
	batch     *recordingBatch
	batches   []*recordingBatch
	asyncArgs []any
}

func (conn *recordingConn) AsyncInsert(
	_ context.Context,
	stringQuery string,
	_ bool,
	args ...any,
) error {
	conn.mu.Lock()
	conn.query = stringQuery
	conn.asyncArgs = args
	conn.mu.Unlock()
	return nil
}

func (conn *recordingConn) PrepareBatch(
	_ context.Context,
	stringQuery string,
	_ ...driver.PrepareBatchOption,
) (driver.Batch, error) {
	conn.mu.Lock()
	conn.query = stringQuery
	conn.queries = append(conn.queries, stringQuery)
	conn.batch = &recordingBatch{}
	conn.batches = append(conn.batches, conn.batch)
	batch := conn.batch
	conn.mu.Unlock()
	return batch, nil
}

type recordingBatch struct {
	driver.Batch
	rows [][]any
	sent bool
}

func (batch *recordingBatch) Append(values ...any) error {
	batch.rows = append(batch.rows, values)
	return nil
}

func (batch *recordingBatch) Rows() int {
	return len(batch.rows)
}

func (batch *recordingBatch) Send() error {
	batch.sent = true
	return nil
}

func (batch *recordingBatch) Close() error {
	return nil
}

func TestInsertTradesUsesOneBatchForWholeMessage(t *testing.T) {
	previousConnect := connect
	recorder := &recordingConn{}
	connect = recorder
	defer func() { connect = previousConnect }()

	err := insertTrades(context.Background(), commands.AllTrades{Items: []commands.Trade{
		{SecId: 1, TradeNo: 10, Time: "14.08.2026 12:00:00"},
		{SecId: 2, TradeNo: 20, Time: "14.08.2026 12:00:01"},
	}})
	if err != nil {
		t.Fatal(err)
	}
	if recorder.query != ChTradesInsertQuery {
		t.Fatalf("query = %q", recorder.query)
	}
	if len(recorder.batch.rows) != 2 {
		t.Fatalf("batch rows = %d, want 2", len(recorder.batch.rows))
	}
	if len(recorder.batch.rows[0]) != 10 {
		t.Fatalf("trade columns = %d, want 10", len(recorder.batch.rows[0]))
	}
	if !recorder.batch.sent {
		t.Fatal("trade batch was not sent")
	}
}

func TestInsertQuotesUsesOneBatchForWholeMessage(t *testing.T) {
	previousConnect := connect
	recorder := &recordingConn{}
	connect = recorder
	defer func() { connect = previousConnect }()

	err := insertQuotes(context.Background(), commands.Quotes{
		Time: time.Date(2026, time.August, 14, 12, 0, 0, 0, time.UTC),
		Items: []commands.Quote{
			{SecId: 1, Price: 100},
			{SecId: 2, Price: 200},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if recorder.query != ChQuotesInsert {
		t.Fatalf("query = %q", recorder.query)
	}
	if len(recorder.batch.rows) != 2 {
		t.Fatalf("batch rows = %d, want 2", len(recorder.batch.rows))
	}
	if len(recorder.batch.rows[0]) != 9 {
		t.Fatalf("quote columns = %d, want 9", len(recorder.batch.rows[0]))
	}
	if !recorder.batch.sent {
		t.Fatal("quote batch was not sent")
	}
}

func TestInsertSecuritiesCarriesCurrency(t *testing.T) {
	previousConnect := connect
	recorder := &recordingConn{}
	connect = recorder
	defer func() { connect = previousConnect }()

	err := insertSecurities(context.Background(), []Security{{
		SecID: 1, SecCode: "RU000A1056U0", Board: "TQCB", SecType: "BOND",
		Currency: "USD", CurrencyID: "RUB",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if recorder.query != ChSecuritiesInsertQuery {
		t.Fatalf("query = %q", recorder.query)
	}
	if recorder.batch == nil || len(recorder.batch.rows) != 1 {
		t.Fatalf("rows = %+v, want 1", recorder.batch)
	}
	row := recorder.batch.rows[0]
	if len(row) != 15 {
		t.Fatalf("securities columns = %d, want 15", len(row))
	}
	if row[13] != "USD" || row[14] != "RUB" {
		t.Fatalf("currency columns = %v/%v, want USD/RUB", row[13], row[14])
	}
	if !recorder.batch.sent {
		t.Fatal("securities batch was not sent")
	}
}

func TestInsertSecInfoWritesCurrentAndHistory(t *testing.T) {
	previousConnect := connect
	recorder := &recordingConn{}
	connect = recorder
	defer func() { connect = previousConnect }()

	err := insertSecInfo(context.Background(), commands.SecInfo{
		SecId:     4917,
		SecName:   "ОФЗ-ПД 26207 03/02/27",
		SecCode:   "SU26207RMFS9",
		Market:    1,
		MatDate:   "03.02.2027",
		FaceValue: 1000,
		Isin:      "RU000A0JS3W6",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(recorder.queries) != 2 || len(recorder.batches) != 2 {
		t.Fatalf("queries = %v, want current + history", recorder.queries)
	}
	if recorder.queries[0] != ChSecInfoInsertQuery || recorder.queries[1] != ChSecInfoHistoryInsertQuery {
		t.Fatalf("queries = %v", recorder.queries)
	}
	current, history := recorder.batches[0], recorder.batches[1]
	if len(current.rows) != 1 || len(history.rows) != 1 {
		t.Fatalf("rows current/history = %d/%d, want 1/1", len(current.rows), len(history.rows))
	}
	if len(current.rows[0]) != 28 {
		t.Fatalf("sec_info columns = %d, want 28", len(current.rows[0]))
	}
	if len(history.rows[0]) != 29 {
		t.Fatalf("history columns = %d, want 29 (loaded_at + sec_info)", len(history.rows[0]))
	}
	if _, ok := history.rows[0][0].(time.Time); !ok {
		t.Fatalf("history loaded_at = %T, want time.Time", history.rows[0][0])
	}
	if !current.sent || !history.sent {
		t.Fatal("sec_info current/history batch was not sent")
	}
}

func TestSchemaHasCurrencyAndSecInfoHistory(t *testing.T) {
	for _, want := range []string{
		"currency String",
		"currencyid String",
	} {
		if !strings.Contains(securitiesDDL, want) {
			t.Fatalf("securities DDL missing %q:\n%s", want, securitiesDDL)
		}
	}
	for _, want := range []string{
		"ADD COLUMN IF NOT EXISTS currency String",
		"ADD COLUMN IF NOT EXISTS currencyid String",
	} {
		if !strings.Contains(securitiesCurrencyAlter, want) {
			t.Fatalf("securities migration missing %q:\n%s", want, securitiesCurrencyAlter)
		}
	}
	for _, want := range []string{
		"CREATE TABLE IF NOT EXISTS transaq_securities_info_history",
		"loaded_at DateTime('Europe/Moscow')",
		"ENGINE = MergeTree",
	} {
		if !strings.Contains(securitiesInfoHistoryDDL, want) {
			t.Fatalf("history DDL missing %q:\n%s", want, securitiesInfoHistoryDDL)
		}
	}
}

func TestClickHouseTargetHidesPassword(t *testing.T) {
	options, err := clickhouse.ParseDSN("clickhouse://default:s3cret@localhost:9000/default")
	if err != nil {
		t.Fatal(err)
	}
	target := clickhouseTarget(options)
	if strings.Contains(target, "s3cret") {
		t.Fatalf("пароль попал в лог: %q", target)
	}
	if target != "localhost:9000/default (user default)" {
		t.Fatalf("target = %q", target)
	}
}
