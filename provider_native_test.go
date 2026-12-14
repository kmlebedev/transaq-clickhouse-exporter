package main

import (
	"context"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"testing"
	"time"

	logtest "github.com/sirupsen/logrus/hooks/test"

	"github.com/kmlebedev/txmlconnector-native/native"
	"github.com/kmlebedev/txmlconnector-native/native/model"
	"github.com/kmlebedev/txmlconnector-native/native/records"
	"github.com/kmlebedev/txmlconnector-native/native/wire"
	"github.com/kmlebedev/txmlconnector-native/native/xmlcompat"
)

func testNativeCatalog() *records.Catalog {
	startup := &model.Startup{
		Boards:      []model.Board{{Num: 1, Code: "TQBR", Byte2: 2}},
		SecTypes:    []model.SecType{{ID: 0}},
		CandleKinds: []model.CandleKind{{ID: 1, Period: 60, Name: "1 мин"}},
	}
	catalog := records.NewCatalog(startup)
	catalog.AddSecurity(records.SecNew{
		SecID:     1,
		Market:    1,
		Kind:      0,
		Class:     'E',
		SecCode:   "SBER",
		ShortName: "Сбербанк",
		Flags:     3,
		Pits: []records.Pit{{
			Board: 1, LotSize: 10, LotDivider: 1, MinStep: 100,
			Decimals: 2, Default: true, PointCost: 1,
		}},
	})
	return catalog
}

type fakeNativeClient struct {
	catalog         *records.Catalog
	subscripts      []native.Subscription
	subscribeCalls  int
	subscribeFailAt int
	history         model.Candles
	positions       []model.SecPosition
	specReply       []byte
	runErr          error
	runEvents       []model.Event
	stats           native.Stats
	closed          bool
}

func (f *fakeNativeClient) Catalog() *records.Catalog { return f.catalog }

func (f *fakeNativeClient) Subscribe(_ context.Context, sub native.Subscription) error {
	f.subscribeCalls++
	if f.subscribeFailAt > 0 && f.subscribeCalls == f.subscribeFailAt {
		return errors.New("broker subscription limit exceeded")
	}
	f.subscripts = append(f.subscripts, sub)
	return nil
}

func (f *fakeNativeClient) History(context.Context, native.HistoryRequest) (model.Candles, error) {
	return f.history, nil
}

func (f *fakeNativeClient) Run(ctx context.Context, _ native.RunOptions, h func([]model.Event) error) error {
	if len(f.runEvents) > 0 {
		if err := h(f.runEvents); err != nil {
			return err
		}
	}
	if f.runErr != nil {
		return f.runErr
	}
	<-ctx.Done()
	return ctx.Err()
}

func (f *fakeNativeClient) SecPositions() []model.SecPosition { return f.positions }

func (f *fakeNativeClient) SecSpec(_ context.Context, _ []uint16) ([]byte, error) {
	return f.specReply, nil
}

func (f *fakeNativeClient) Stats() native.Stats { return f.stats }

func (f *fakeNativeClient) Logout(context.Context) error { return nil }

func (f *fakeNativeClient) Close() error {
	f.closed = true
	return nil
}

func newTestNativeSession(t *testing.T) (*nativeSession, *fakeNativeClient) {
	t.Helper()
	fake := &fakeNativeClient{catalog: testNativeCatalog()}
	session, err := newNativeSession(fake)
	if err != nil {
		t.Fatal(err)
	}
	return session, fake
}

func TestNativeSessionCatalog(t *testing.T) {
	session, _ := newTestNativeSession(t)
	catalog := session.Catalog()
	if len(catalog.Securities) != 1 {
		t.Fatalf("securities = %+v", catalog.Securities)
	}
	sec := catalog.Securities[0]
	if sec.SecID != 1 || sec.SecCode != "SBER" || sec.Board != "TQBR" || sec.SecType != "SHARE" || !sec.Active {
		t.Fatalf("security = %+v", sec)
	}
	if len(catalog.CandleKinds) != 1 || catalog.CandleKinds[0].ID != 1 || catalog.CandleKinds[0].Period != 60 {
		t.Fatalf("candle kinds = %+v", catalog.CandleKinds)
	}
}

func TestNativeSessionSubscribe(t *testing.T) {
	session, fake := newTestNativeSession(t)
	err := session.Subscribe(context.Background(), Subscription{
		AllTrades:  []Symbol{{Board: "TQBR", SecCode: "SBER"}},
		Quotations: []Symbol{{Board: "TQBR", SecCode: "SBER"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(fake.subscripts) != 2 {
		t.Fatalf("subscriptions = %+v", fake.subscripts)
	}
	if fake.subscripts[0].AllTrades[0].SecCode != "SBER" || len(fake.subscripts[1].Quotations) != 1 {
		t.Fatalf("subscriptions = %+v", fake.subscripts)
	}
}

func TestNativeSessionNormalizeEvents(t *testing.T) {
	session, _ := newTestNativeSession(t)

	trade, ok := session.normalize(&model.Trade{
		SecID: 1, Board: "TQBR", SecCode: "SBER", TradeNo: 7,
		Time:     time.Unix(100, 0).UTC(),
		Price:    model.Decimal{Units: 30512, Scale: 2},
		Quantity: 3, BuySell: 'B', Period: 'N', OpenInterest: 5,
	})
	if !ok {
		t.Fatal("trade не нормализован")
	}
	tradeEvent := trade.(TradeEvent)
	if tradeEvent.Price != 305.12 || tradeEvent.BuySell != "B" || tradeEvent.Period != "N" || tradeEvent.Quantity != 3 {
		t.Fatalf("trade = %+v", tradeEvent)
	}

	quotes, ok := session.normalize(&model.Quotes{
		SecID: 1, Board: "TQBR", Symbol: model.Symbol{SecCode: "SBER"},
		Levels: []model.Quote{{Price: model.Decimal{Units: 100, Scale: 2}, Buy: 4, Sell: -1}},
	})
	if !ok {
		t.Fatal("quotes не нормализованы")
	}
	quotesEvent := quotes.(QuotesEvent)
	if quotesEvent.Levels[0].Price != 1 || quotesEvent.Levels[0].Sell != -1 {
		t.Fatalf("quotes = %+v", quotesEvent)
	}

	time10 := "10:00:00"
	open, last := model.Decimal{Units: 100, Scale: 2}, model.Decimal{Units: 101, Scale: 2}
	quantity := int64(2)
	quotation, ok := session.normalize(&model.Quotation{
		SecID: 1, Board: "TQBR", Symbol: model.Symbol{SecCode: "SBER"},
		Fields: model.QuotationFields{Time: &time10, Open: &open, Last: &last, Quantity: &quantity},
	})
	if !ok {
		t.Fatal("quotation не нормализована")
	}
	quotationEvent := quotation.(QuotationEvent)
	if quotationEvent.Time != "10:00:00" || quotationEvent.Last != 1.01 || quotationEvent.Quantity != 2 {
		t.Fatalf("quotation = %+v", quotationEvent)
	}

	status, ok := session.normalize(model.ServerStatus{Connected: true, Recover: true})
	if !ok || status.(StatusEvent).Recover != true {
		t.Fatalf("status = %+v", status)
	}
	unknown, ok := session.normalize(model.UnknownRecord{Tag: 0x99, Offset: 3})
	if !ok || unknown.(UnknownEvent).Tag != 0x99 {
		t.Fatalf("unknown = %+v", unknown)
	}
}

func TestSecurityFromModelCarriesCurrency(t *testing.T) {
	got := securityFromModel(model.Security{
		SecID: 1, SecCode: "RU000A1056U0", Board: "TQCB",
		Currency: "USD", CurrencyID: "RUB",
	})
	if got.Currency != "USD" || got.CurrencyID != "RUB" {
		t.Fatalf("currency = %q/%q, want USD/RUB", got.Currency, got.CurrencyID)
	}
}

func TestNativeSessionSecuritiesInfo(t *testing.T) {
	session, fake := newTestNativeSession(t)
	var w wire.Writer
	w.Uint16(1)
	mask := int64(1<<3 | 1<<8 | 1<<9 | 1<<10 | 1<<11 | 1<<36)
	w.Int64(mask)
	w.Int64(100000) // facevalue, hundredths
	w.Int32(20000)  // mat_date, days
	w.Int32(1234)   // coupon_value, hundredths
	w.Int32(182)    // coupon_period
	w.Int32(20090)  // coupon_date, days
	w.String("RU000A0JS3W6", 12)
	fake.specReply = w.Bytes()

	infos, failed, err := session.SecuritiesInfo(context.Background(), []Symbol{{Board: "TQBR", SecCode: "SBER"}})
	if err != nil {
		t.Fatal(err)
	}
	if failed != 0 {
		t.Fatalf("failed = %d, want 0", failed)
	}
	if len(infos) != 1 {
		t.Fatalf("infos = %+v", infos)
	}
	info := infos[0]
	if info.FaceValue != 1000 || info.CouponPeriod != 182 || info.ISIN != "RU000A0JS3W6" {
		t.Fatalf("info = %+v", info)
	}
	if info.MatDate == nil || info.CouponDate == nil {
		t.Fatalf("даты не разобраны: %+v", info)
	}
}

func TestNativeSessionPositions(t *testing.T) {
	session, fake := newTestNativeSession(t)
	fake.positions = []model.SecPosition{{SecID: 1, SecCode: "SBER"}}
	positions := session.Positions()
	if len(positions) != 1 || positions[0] != (Symbol{Board: "TQBR", SecCode: "SBER"}) {
		t.Fatalf("positions = %+v", positions)
	}
}

func TestNativeSessionRunDeliversNormalizedEvents(t *testing.T) {
	session, fake := newTestNativeSession(t)
	fake.runEvents = []model.Event{&model.Trade{
		SecID: 1, Board: "TQBR", SecCode: "SBER",
		Price: model.Decimal{Units: 100, Scale: 2}, Quantity: 1,
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var got []Event
	done := make(chan error, 1)
	go func() {
		done <- session.Run(ctx, func(event Event) error {
			got = append(got, event)
			cancel()
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run не завершился")
	}
	if len(got) != 1 {
		t.Fatalf("events = %+v", got)
	}
	if _, ok := got[0].(TradeEvent); !ok {
		t.Fatalf("event = %T", got[0])
	}
}

func TestNativeProviderOpenUsesDialHook(t *testing.T) {
	setTransaqEnv(t)
	fake := &fakeNativeClient{catalog: testNativeCatalog()}
	previous := dialNativeClient
	dialNativeClient = func(context.Context, native.ClientConfig) (nativeSessionClient, error) {
		return fake, nil
	}
	t.Cleanup(func() { dialNativeClient = previous })

	provider, err := newNativeProvider()
	if err != nil {
		t.Fatal(err)
	}
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := session.(*nativeSession); !ok {
		t.Fatalf("session = %T", session)
	}
	if err := session.Close(); err != nil {
		t.Fatal(err)
	}
	if !fake.closed {
		t.Fatal("Close не закрыл native-клиент")
	}
}

func TestNativeProviderDialError(t *testing.T) {
	setTransaqEnv(t)
	previous := dialNativeClient
	dialNativeClient = func(context.Context, native.ClientConfig) (nativeSessionClient, error) {
		return nil, errors.New("dial failed")
	}
	t.Cleanup(func() { dialNativeClient = previous })

	provider, err := newNativeProvider()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := provider.Open(context.Background()); err == nil {
		t.Fatal("Open вернул сессию при ошибке Dial")
	}
}

func TestCandlesFromModelSkipsInvalidTime(t *testing.T) {
	items := []model.Candle{
		{Open: model.Decimal{Units: 100, Scale: 2}},
		{Time: time.Unix(100, 0).UTC(), Open: model.Decimal{Units: 100, Scale: 2}},
	}
	candles := candlesFromModel(items)
	if len(candles) != 1 || !candles[0].Time.Equal(time.Unix(100, 0).UTC()) {
		t.Fatalf("candles = %+v", candles)
	}
}

func TestNativeSessionHistory(t *testing.T) {
	session, fake := newTestNativeSession(t)
	fake.history = model.Candles{Items: []model.Candle{{
		Time:   time.Unix(100, 0).UTC(),
		Open:   model.Decimal{Units: 100, Scale: 2},
		Close:  model.Decimal{Units: 101, Scale: 2},
		High:   model.Decimal{Units: 102, Scale: 2},
		Low:    model.Decimal{Units: 99, Scale: 2},
		Volume: 10,
	}}}
	candles, err := session.History(context.Background(), HistoryRequest{
		Symbol: Symbol{Board: "TQBR", SecCode: "SBER"},
		Period: 1,
		Count:  10,
		Reset:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(candles) != 1 || candles[0].Close != 1.01 || candles[0].Volume != 10 {
		t.Fatalf("candles = %+v", candles)
	}
}

// The native client reports securities that arrive after Dial as
// model.SecuritiesAdded; the session adds them to its catalog (so the catalog
// log and sec_info see them) and hands them to the exporter once.
func TestNativeSessionNormalizeSecuritiesAdded(t *testing.T) {
	session, fake := newTestNativeSession(t)
	gazp := records.SecNew{
		SecID: 2, Market: 1, Class: 'E', SecCode: "GAZP", ShortName: "Газпром", Flags: 3,
		Pits: []records.Pit{{Board: 1, LotSize: 10, LotDivider: 1, MinStep: 1, Decimals: 2, Default: true, PointCost: 1}},
	}
	fake.catalog.AddSecurity(gazp)
	added := &model.SecuritiesAdded{Items: []model.Security{xmlcompat.Security(fake.catalog.Startup(), gazp)}}

	event, ok := session.normalize(added)
	if !ok {
		t.Fatal("SecuritiesAdded not normalized")
	}
	got, ok := event.(CatalogAddedEvent)
	if !ok || len(got.Securities) != 1 || got.Securities[0].SecCode != "GAZP" || got.Securities[0].Board != "TQBR" {
		t.Fatalf("event = %#v, want CatalogAddedEvent with GAZP on TQBR", event)
	}
	if catalog := session.Catalog(); len(catalog.Securities) != 2 {
		t.Fatalf("session catalog = %+v, want SBER and GAZP", catalog.Securities)
	}
	if _, ok := session.secBySymbol[Symbol{Board: "TQBR", SecCode: "GAZP"}]; !ok {
		t.Fatal("GAZP missing from secBySymbol: sec_info for a late bond would be skipped")
	}
	if symbol, ok := session.index.symbolByID(2); !ok || symbol.SecCode != "GAZP" {
		t.Fatalf("index has no secid 2: %+v", symbol)
	}

	if event, ok := session.normalize(added); ok {
		t.Fatalf("repeated SecuritiesAdded produced %#v, want nothing new", event)
	}
	if catalog := session.Catalog(); len(catalog.Securities) != 2 {
		t.Fatalf("repeat duplicated the catalog: %+v", catalog.Securities)
	}
}

func testBondNativeCatalog() *records.Catalog {
	startup := &model.Startup{
		Boards: []model.Board{
			{Num: 1, Code: "TQCB", Byte2: 2},
			{Num: 2, Code: "TQOB", Byte2: 2},
			{Num: 3, Code: "TQOY", Byte2: 2},
		},
		SecTypes:    []model.SecType{{ID: 0}},
		CandleKinds: []model.CandleKind{{ID: 1, Period: 60, Name: "1 мин"}},
	}
	catalog := records.NewCatalog(startup)
	add := func(secID uint16, board uint16, code string) {
		catalog.AddSecurity(records.SecNew{
			SecID: secID, Market: 1, Kind: 0, Class: 'E', SecCode: code, ShortName: code, Flags: 3,
			Pits: []records.Pit{{Board: board, LotSize: 1, LotDivider: 1, MinStep: 1, Decimals: 2, Default: true, PointCost: 1}},
		})
	}
	add(10, 1, "TQCB1")
	add(20, 2, "TQOB1")
	add(30, 3, "TQOY1")
	return catalog
}

func validUUID4(value string) bool {
	return regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`).MatchString(value)
}

func TestNativeSessionSubscribeQuotesBatches(t *testing.T) {
	session, fake := newTestNativeSession(t)
	symbols := make([]Symbol, 1001)
	for i := range symbols {
		symbols[i] = Symbol{Board: "TQCB", SecCode: fmt.Sprintf("B%04d", i)}
	}
	if err := session.Subscribe(context.Background(), Subscription{Quotes: symbols}); err != nil {
		t.Fatal(err)
	}
	if len(fake.subscripts) != 3 {
		t.Fatalf("subscriptions = %d, want 3 batches of 500/500/1", len(fake.subscripts))
	}
	wantSizes := []int{500, 500, 1}
	for i, sub := range fake.subscripts {
		if len(sub.Quotes) != wantSizes[i] {
			t.Fatalf("batch %d quotes = %d, want %d", i, len(sub.Quotes), wantSizes[i])
		}
		if len(sub.AllTrades) != 0 || len(sub.Quotations) != 0 {
			t.Fatalf("batch %d mixed feeds: %+v", i, sub)
		}
	}
}

func TestNativeSessionSubscribeQuoteBatchFailureLogsLimit(t *testing.T) {
	hook := logtest.NewGlobal()
	defer hook.Reset()
	session, fake := newTestNativeSession(t)
	fake.subscribeFailAt = 2
	symbols := make([]Symbol, 1001)
	for i := range symbols {
		symbols[i] = Symbol{Board: "TQCB", SecCode: fmt.Sprintf("B%04d", i)}
	}
	err := session.Subscribe(context.Background(), Subscription{Quotes: symbols})
	if err == nil {
		t.Fatal("want error for failed quotes batch")
	}
	for _, want := range []string{"quotes", "batch 2/3", "500"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want %q", err, want)
		}
	}
	if len(fake.subscripts) != 1 || fake.subscribeCalls != 2 {
		t.Fatalf("subs=%d calls=%d, want stop after failed batch", len(fake.subscripts), fake.subscribeCalls)
	}
	found := false
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "batch 2/3") && strings.Contains(entry.Message, "limit 500") {
			found = true
		}
	}
	if !found {
		t.Fatal("batch failure log with limit 500 not found")
	}
}

func TestNativeSessionQuotesIdentityMetadataAndOrder(t *testing.T) {
	fake := &fakeNativeClient{catalog: testBondNativeCatalog()}
	session, err := newNativeSession(fake)
	if err != nil {
		t.Fatal(err)
	}
	yield := 350
	fake.runEvents = []model.Event{
		&model.Quotes{
			SecID: 10, Board: "TQCB", Symbol: model.Symbol{Board: "TQCB", SecCode: "TQCB1"},
			Levels: []model.Quote{{
				Price: model.Decimal{Units: 10050, Scale: 4}, Source: "MMBR", Yield: &yield, Buy: -1, Sell: 5,
			}},
		},
		&model.Quotes{SecID: 999}, // unknown symbol with empty identity: dropped
		&model.Quotes{
			SecID: 20, Board: "TQOB", Symbol: model.Symbol{Board: "TQOB", SecCode: "TQOB1"},
			Levels: []model.Quote{{Price: model.Decimal{Units: 10100, Scale: 4}, Buy: 2}},
		},
		// Late/duplicate catalog data must not change the identity resolved by secid.
		&model.Quotes{
			SecID: 10, Board: "TQBR", Symbol: model.Symbol{Board: "TQBR", SecCode: "WRONG"},
			Levels: []model.Quote{{Price: model.Decimal{Units: 10200, Scale: 4}, Sell: 1}},
		},
	}
	start := time.Now().UTC().Add(-time.Millisecond)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var got []QuotesEvent
	done := make(chan error, 1)
	go func() {
		done <- session.Run(ctx, func(event Event) error {
			quotes, ok := event.(QuotesEvent)
			if !ok {
				return nil
			}
			got = append(got, quotes)
			if len(got) == 3 {
				cancel()
			}
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not finish")
	}
	end := time.Now().UTC().Add(time.Millisecond)
	if len(got) != 3 {
		t.Fatalf("quotes events = %d, want 3: %+v", len(got), got)
	}
	if !validUUID4(session.sessionID) || !validUUID4(got[0].SessionID) {
		t.Fatalf("session_id = %q / %q, want UUID v4", session.sessionID, got[0].SessionID)
	}
	wantSymbols := []Symbol{{Board: "TQCB", SecCode: "TQCB1"}, {Board: "TQOB", SecCode: "TQOB1"}, {Board: "TQCB", SecCode: "TQCB1"}}
	for i, event := range got {
		if event.SessionID != session.sessionID {
			t.Fatalf("event %d session_id = %q, want %q", i, event.SessionID, session.sessionID)
		}
		if event.Seq != uint64(i+1) {
			t.Fatalf("event %d seq = %d, want %d", i, event.Seq, i+1)
		}
		if event.Board != wantSymbols[i].Board || event.SecCode != wantSymbols[i].SecCode {
			t.Fatalf("event %d identity = %s:%s, want %s", i, event.Board, event.SecCode, wantSymbols[i])
		}
		if event.ObservedAt.Location() != time.UTC || event.RecvTS.Location() != time.UTC {
			t.Fatalf("event %d timestamps not UTC: %v / %v", i, event.ObservedAt, event.RecvTS)
		}
		if event.ObservedAt.Nanosecond()%int(time.Millisecond) != 0 {
			t.Fatalf("event %d observed_at not ms precision: %v", i, event.ObservedAt)
		}
		if event.RecvTS.Nanosecond()%int(time.Microsecond) != 0 {
			t.Fatalf("event %d recv_ts not us precision: %v", i, event.RecvTS)
		}
		if event.ObservedAt.Before(start) || event.RecvTS.After(end) || event.ObservedAt.After(event.RecvTS) {
			t.Fatalf("event %d timestamps out of order: observed=%v recv=%v", i, event.ObservedAt, event.RecvTS)
		}
	}
	first := got[0].Levels
	if len(first) != 1 || first[0].Price != 1.005 || first[0].Source != "MMBR" || first[0].Yield != 350 ||
		first[0].Buy != -1 || first[0].Sell != 5 {
		t.Fatalf("levels = %+v", first)
	}

	other, err := newNativeSession(fake)
	if err != nil {
		t.Fatal(err)
	}
	if other.sessionID == session.sessionID {
		t.Fatal("session_id must be generated per connection")
	}
}

func TestNativeSessionLateCatalogKeepsIdentity(t *testing.T) {
	session, _ := newTestNativeSession(t)
	event, ok := session.normalize(&model.Quotes{SecID: 1, Board: "TQBR", Symbol: model.Symbol{Board: "TQBR", SecCode: "SBER"}})
	if !ok {
		t.Fatal("initial quotes dropped")
	}
	initial := event.(QuotesEvent)

	// Same secid with changed board/code: repeat/late catalog must not rewrite identity.
	if added := session.addSecurities([]model.Security{{SecID: 1, Active: true, Board: "TQOB", SecCode: "OTHER"}}); len(added) != 0 {
		t.Fatalf("repeat secid added: %+v", added)
	}
	event, ok = session.normalize(&model.Quotes{SecID: 1, Board: "TQOB", Symbol: model.Symbol{Board: "TQOB", SecCode: "OTHER"}})
	if !ok {
		t.Fatal("quotes after repeat catalog dropped")
	}
	if got := event.(QuotesEvent); got.Board != initial.Board || got.SecCode != initial.SecCode {
		t.Fatalf("identity changed: %s:%s -> %s:%s", initial.Board, initial.SecCode, got.Board, got.SecCode)
	}

	// A new secid for the same board:sec_code keeps the same stable identity.
	if added := session.addSecurities([]model.Security{{SecID: 2, Active: true, Board: "TQBR", SecCode: "SBER"}}); len(added) != 1 {
		t.Fatalf("new secid not added: %+v", added)
	}
	event, ok = session.normalize(&model.Quotes{SecID: 2})
	if !ok {
		t.Fatal("quotes for late secid dropped")
	}
	if got := event.(QuotesEvent); got.Board != "TQBR" || got.SecCode != "SBER" {
		t.Fatalf("late secid identity = %s:%s", got.Board, got.SecCode)
	}
}

func TestNativeSessionNormalizeUnknownQuotesDropped(t *testing.T) {
	session, _ := newTestNativeSession(t)
	if event, ok := session.normalize(&model.Quotes{SecID: 999}); ok {
		t.Fatalf("unknown quotes emitted %#v, want dropped", event)
	}
}

func TestNativeSessionQuotesYieldPresence(t *testing.T) {
	fake := &fakeNativeClient{catalog: testBondNativeCatalog()}
	session, err := newNativeSession(fake)
	if err != nil {
		t.Fatal(err)
	}
	zero := 0
	fake.runEvents = []model.Event{&model.Quotes{
		SecID: 10, Board: "TQCB", Symbol: model.Symbol{Board: "TQCB", SecCode: "TQCB1"},
		Levels: []model.Quote{
			{Price: model.Decimal{Units: 10000, Scale: 4}, Buy: 5},
			{Price: model.Decimal{Units: 10010, Scale: 4}, Yield: &zero, Sell: 7},
		},
	}}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var got QuotesEvent
	done := make(chan error, 1)
	go func() {
		done <- session.Run(ctx, func(event Event) error {
			if quotes, ok := event.(QuotesEvent); ok {
				got = quotes
				cancel()
			}
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not finish")
	}
	if len(got.Levels) != 2 {
		t.Fatalf("levels = %+v", got.Levels)
	}
	if got.Levels[0].YieldValid || got.Levels[0].Yield != 0 {
		t.Fatalf("absent yield must keep YieldValid=false: %+v", got.Levels[0])
	}
	if !got.Levels[1].YieldValid || got.Levels[1].Yield != 0 {
		t.Fatalf("present zero yield must keep YieldValid=true: %+v", got.Levels[1])
	}
}

func TestNativeSessionRecoverRotatesSessionAndResetsSeq(t *testing.T) {
	fake := &fakeNativeClient{catalog: testBondNativeCatalog()}
	session, err := newNativeSession(fake)
	if err != nil {
		t.Fatal(err)
	}
	oldID := session.sessionID
	makeQuotes := func(units int64) *model.Quotes {
		return &model.Quotes{
			SecID: 10, Board: "TQCB", Symbol: model.Symbol{Board: "TQCB", SecCode: "TQCB1"},
			Levels: []model.Quote{{Price: model.Decimal{Units: units, Scale: 4}, Buy: 1}},
		}
	}
	fake.runEvents = []model.Event{
		makeQuotes(10000),
		model.ServerStatus{Connected: true, Recover: true},
		model.ServerStatus{Connected: true},
		makeQuotes(10010),
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var events []Event
	done := make(chan error, 1)
	go func() {
		done <- session.Run(ctx, func(event Event) error {
			events = append(events, event)
			if len(events) == 4 {
				cancel()
			}
			return nil
		})
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("Run did not finish")
	}
	if len(events) != 4 {
		t.Fatalf("events = %d, want 4: %+v", len(events), events)
	}
	first, ok := events[0].(QuotesEvent)
	if !ok || first.SessionID != oldID || first.Seq != 1 {
		t.Fatalf("first quotes = %+v, want old session seq 1", events[0])
	}
	recoverEvent, ok := events[1].(StatusEvent)
	if !ok || !recoverEvent.Recover || recoverEvent.SessionID != oldID {
		t.Fatalf("recover status = %+v, want old session id", events[1])
	}
	if recoverEvent.ObservedAt.Location() != time.UTC || recoverEvent.RecvTS.Location() != time.UTC ||
		recoverEvent.ObservedAt.Nanosecond()%int(time.Millisecond) != 0 ||
		recoverEvent.RecvTS.Nanosecond()%int(time.Microsecond) != 0 {
		t.Fatalf("recover status timestamps = %v / %v", recoverEvent.ObservedAt, recoverEvent.RecvTS)
	}
	connected, ok := events[2].(StatusEvent)
	if !ok || !connected.Connected || connected.Recover || connected.SessionID == oldID ||
		!validUUID4(connected.SessionID) {
		t.Fatalf("connected status = %+v, want new UUID session id", events[2])
	}
	second, ok := events[3].(QuotesEvent)
	if !ok || second.SessionID != connected.SessionID || second.SessionID == oldID || second.Seq != 1 {
		t.Fatalf("second quotes = %+v, want new session seq 1", events[3])
	}
	if session.sessionID != connected.SessionID {
		t.Fatalf("session id = %q, want %q", session.sessionID, connected.SessionID)
	}
}
