package main

import (
	"context"
	"testing"
	"time"
)

// lateCatalogSession opens with a catalog of one future, like the night
// restart of 2026-11-10 05:55 (FUT 849/7/7, TQBR 0/0/0), and then delivers the
// stock section while running.
type lateCatalogSession struct {
	catalogSession
	late []Security
}

func (s *lateCatalogSession) Run(ctx context.Context, handler func(Event) error) error {
	if err := handler(CatalogAddedEvent{Securities: s.late}); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func TestRunExporterSessionSubscribesLateCatalog(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "SBER,MXZ6")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	session := &lateCatalogSession{
		catalogSession: catalogSession{
			catalog: Catalog{Securities: []Security{{
				SecID: 4, Active: true, SecCode: "MXZ6", Board: "FUT", SecType: "FUT",
			}}},
			subscribed: make(chan Subscription, 4),
		},
		late: []Security{
			{SecID: 1, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
			{SecID: 2, Active: true, SecCode: "ABRD", Board: "TQBR", SecType: "SHARE"}, // не во вселенной
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, exportConfigFromEnv()) }()

	var subs []Subscription
	for len(subs) < 2 {
		select {
		case sub := <-session.subscribed:
			subs = append(subs, sub)
		case <-time.After(time.Second):
			cancel()
			<-done
			t.Fatalf("подписок %d, want 2 (первичная + догруженный каталог): %+v", len(subs), subs)
		}
	}
	if len(subs[0].AllTrades) != 1 || subs[0].AllTrades[0].SecCode != "MXZ6" {
		t.Fatalf("первичная подписка = %+v, want MXZ6", subs[0])
	}
	if len(subs[1].AllTrades) != 1 || subs[1].AllTrades[0].SecCode != "SBER" {
		t.Fatalf("дозаказ = %+v, want только SBER", subs[1])
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

type dailyLateCatalogSession struct {
	lateCatalogSession
	history chan HistoryRequest
}

func (s *dailyLateCatalogSession) History(_ context.Context, req HistoryRequest) ([]Candle, error) {
	select {
	case s.history <- req:
	default:
	}
	now := currentTime().In(moscowLocation)
	yesterday := time.Date(now.Year(), now.Month(), now.Day()-1, 0, 0, 0, 0, moscowLocation)
	return []Candle{{Time: yesterday, Volume: 10}}, nil
}

func TestRunExporterSessionAddsLateCatalogToDailyHistory(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()
	previousTime := currentTime
	fixedNow := mskDate(2026, time.December, 15).Add(12 * time.Hour)
	currentTime = func() time.Time { return fixedNow }
	defer func() { currentTime = previousTime }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "SBER,MXZ6")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_DAILY_HISTORY", "true")
	t.Setenv("EXPORT_DAILY_HISTORY_COUNT", "3")

	session := &dailyLateCatalogSession{
		lateCatalogSession: lateCatalogSession{
			catalogSession: catalogSession{
				catalog: Catalog{
					Securities: []Security{{
						SecID: 4, Active: true, SecCode: "MXZ6", Board: "FUT", SecType: "FUT",
					}},
					CandleKinds: []CandleKind{{ID: 5, Period: 86400, Name: "1 день"}},
				},
				subscribed: make(chan Subscription, 4),
			},
			late: []Security{
				{SecID: 1, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
			},
		},
		history: make(chan HistoryRequest, 16),
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, exportConfigFromEnv()) }()

	requests := make(map[string]int)
	found := false
	deadline := time.After(2 * time.Second)
	for !found {
		select {
		case req := <-session.history:
			requests[req.Symbol.SecCode]++
			if req.Symbol.SecCode == "SBER" {
				found = true
			}
		case <-deadline:
			cancel()
			<-done
			t.Fatal("daily history did not request late catalog security SBER")
		}
	}
	time.Sleep(50 * time.Millisecond)
	for {
		select {
		case req := <-session.history:
			requests[req.Symbol.SecCode]++
		default:
			goto drained
		}
	}
drained:
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if requests["SBER"] != 1 || requests["MXZ6"] != 1 {
		t.Fatalf("daily history requests = %v, want one SBER and one MXZ6", requests)
	}
}

// Догруженные бумаги вне вселенной не дают пустого subscribe.
func TestRunExporterSessionLateCatalogOutsideUniverse(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "MXZ6")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	session := &lateCatalogSession{
		catalogSession: catalogSession{
			catalog: Catalog{Securities: []Security{{
				SecID: 4, Active: true, SecCode: "MXZ6", Board: "FUT", SecType: "FUT",
			}}},
			subscribed: make(chan Subscription, 4),
		},
		late: []Security{{SecID: 2, Active: true, SecCode: "ABRD", Board: "TQBR", SecType: "SHARE"}},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, exportConfigFromEnv()) }()
	<-session.subscribed
	time.Sleep(50 * time.Millisecond)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if session.subscribedN != 1 {
		t.Fatalf("subscribe calls = %d, want 1", session.subscribedN)
	}
}

func TestRunExporterSessionSubscribesLateCatalogOrderbook(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	session := &lateCatalogSession{
		catalogSession: catalogSession{
			catalog: Catalog{Securities: []Security{{
				SecID: 10, Active: true, SecCode: "TQCB1", Board: "TQCB", SecType: "BOND",
			}}},
			subscribed: make(chan Subscription, 4),
		},
		late: []Security{
			{SecID: 11, Active: true, SecCode: "TQCB2", Board: "TQCB", SecType: "BOND"},
			{SecID: 12, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
		},
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, cfg) }()

	var subs []Subscription
	for len(subs) < 2 {
		select {
		case sub := <-session.subscribed:
			subs = append(subs, sub)
		case <-time.After(time.Second):
			cancel()
			<-done
			t.Fatalf("subscriptions = %d, want 2: %+v", len(subs), subs)
		}
	}
	if len(subs[0].Quotes) != 1 || subs[0].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("initial quotes = %+v", subs[0].Quotes)
	}
	if len(subs[1].Quotes) != 1 || subs[1].Quotes[0] != (Symbol{Board: "TQCB", SecCode: "TQCB2"}) {
		t.Fatalf("late quotes = %+v", subs[1].Quotes)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}
