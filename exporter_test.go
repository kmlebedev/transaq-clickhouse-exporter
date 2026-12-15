package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	logtest "github.com/sirupsen/logrus/hooks/test"
)

type fakeSession struct {
	run        func(context.Context, func(Event) error) error
	closeCount int
}

func (s *fakeSession) Run(ctx context.Context, handler func(Event) error) error {
	if s.run != nil {
		return s.run(ctx, handler)
	}
	<-ctx.Done()
	return nil
}

func (s *fakeSession) Close() error {
	s.closeCount++
	return nil
}

type fakeProvider struct {
	mu      sync.Mutex
	opens   int
	factory func(attempt int) (Session, error)
}

func (p *fakeProvider) Name() string { return "fake" }

func (p *fakeProvider) Open(context.Context) (Session, error) {
	p.mu.Lock()
	p.opens++
	attempt := p.opens
	p.mu.Unlock()
	return p.factory(attempt)
}

func TestRunExporterReopensAfterFailure(t *testing.T) {
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt == 1 {
			return &fakeSession{run: func(context.Context, func(Event) error) error {
				return errors.New("session failed")
			}}, nil
		}
		return &fakeSession{run: func(context.Context, func(Event) error) error {
			return nil
		}}, nil
	}}
	err := runExporter(context.Background(), provider, exportConfig{}, reconnectConfig{
		RetryMin:           time.Millisecond,
		RetryMax:           2 * time.Millisecond,
		SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if provider.opens != 2 {
		t.Fatalf("opens = %d, want 2", provider.opens)
	}
}

func TestRunExporterRetriesOpenErrors(t *testing.T) {
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt < 3 {
			return nil, errors.New("dial failed")
		}
		return &fakeSession{run: func(context.Context, func(Event) error) error {
			return nil
		}}, nil
	}}
	err := runExporter(context.Background(), provider, exportConfig{}, reconnectConfig{
		RetryMin:           time.Millisecond,
		RetryMax:           2 * time.Millisecond,
		SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if provider.opens != 3 {
		t.Fatalf("opens = %d, want 3", provider.opens)
	}
}

func TestRunExporterStopsOnContextCancel(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	provider := &fakeProvider{factory: func(int) (Session, error) {
		return &fakeSession{run: func(ctx context.Context, _ func(Event) error) error {
			<-ctx.Done()
			return nil
		}}, nil
	}}
	done := make(chan error, 1)
	go func() {
		done <- runExporter(ctx, provider, exportConfig{}, defaultReconnectConfig())
	}()
	time.Sleep(50 * time.Millisecond)
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		t.Fatal("runExporter не остановился по отмене контекста")
	}
}

type catalogSession struct {
	catalog      Catalog
	subscribeErr error
	subscribed   chan Subscription
	subscribedN  int
	mu           sync.Mutex
}

type reloadCatalogSession struct {
	catalogSession
	run func(context.Context) error
}

func (s *reloadCatalogSession) Run(ctx context.Context, _ func(Event) error) error {
	if s.run != nil {
		return s.run(ctx)
	}
	<-ctx.Done()
	return nil
}

func (s *catalogSession) Catalog() Catalog { return s.catalog }

func (s *catalogSession) Subscribe(_ context.Context, sub Subscription) error {
	s.mu.Lock()
	s.subscribedN++
	s.mu.Unlock()
	select {
	case s.subscribed <- sub:
	default:
	}
	return s.subscribeErr
}

func (s *catalogSession) Run(ctx context.Context, _ func(Event) error) error {
	<-ctx.Done()
	return nil
}

func (s *catalogSession) Close() error { return nil }

func oneSecurityCatalog() Catalog {
	return Catalog{Securities: []Security{{
		SecID: 1, Active: true, SecCode: "SBER", ShortName: "Сбербанк", Board: "TQBR", SecType: "SHARE",
	}}}
}

func TestRunExporterReloadsUniverseOnReconnect(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	path := filepath.Join(t.TempDir(), "universe.txt")
	if err := os.WriteFile(path, []byte("SBER\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", path)
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	catalog := Catalog{Securities: []Security{
		{SecID: 1, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
		{SecID: 2, Active: true, SecCode: "GAZP", Board: "TQBR", SecType: "SHARE"},
	}}
	firstSub := make(chan Subscription, 1)
	secondSub := make(chan Subscription, 1)
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt == 1 {
			return &reloadCatalogSession{
				catalogSession: catalogSession{catalog: catalog, subscribed: firstSub},
				run: func(context.Context) error {
					if err := os.WriteFile(path, []byte("GAZP\n"), 0o644); err != nil {
						return err
					}
					return errors.New("session failed")
				},
			}, nil
		}
		return &reloadCatalogSession{
			catalogSession: catalogSession{catalog: catalog, subscribed: secondSub},
			run:            func(context.Context) error { return nil },
		}, nil
	}}
	loader := newConfigLoader(loadExportConfig)
	err := runExporterWithConfigLoader(context.Background(), provider, loader.Load, reconnectConfig{
		RetryMin:           time.Millisecond,
		RetryMax:           2 * time.Millisecond,
		SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	if provider.opens != 2 {
		t.Fatalf("opens = %d, want 2", provider.opens)
	}
	first := <-firstSub
	if len(first.AllTrades) != 1 || first.AllTrades[0].SecCode != "SBER" {
		t.Fatalf("first subscription = %+v, want SBER", first)
	}
	second := <-secondSub
	if len(second.AllTrades) != 1 || second.AllTrades[0].SecCode != "GAZP" {
		t.Fatalf("second subscription = %+v, want GAZP", second)
	}
}

func TestRunExporterSessionSubscribesPlan(t *testing.T) {
	previousConnect := connect
	recorder := &recordingConn{}
	connect = recorder
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "SBER")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	session := &catalogSession{catalog: oneSecurityCatalog(), subscribed: make(chan Subscription, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, exportConfigFromEnv()) }()

	var sub Subscription
	select {
	case sub = <-session.subscribed:
	case <-time.After(time.Second):
		cancel()
		<-done
		t.Fatal("подписка не отправлена")
	}
	if len(sub.AllTrades) != 1 || sub.AllTrades[0].SecCode != "SBER" {
		t.Fatalf("subscription = %+v", sub)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if session.subscribedN != 1 {
		t.Fatalf("subscribe calls = %d, want 1", session.subscribedN)
	}
	if recorder.query != ChSecuritiesInsertQuery {
		t.Fatalf("securities insert query = %q", recorder.query)
	}
}

func TestRunExporterSessionSubscriptionFailure(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "SBER")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	session := &catalogSession{
		catalog:      oneSecurityCatalog(),
		subscribeErr: errors.New("temporary restore failure"),
		subscribed:   make(chan Subscription, 1),
	}
	err := runExporterSession(context.Background(), session, exportConfigFromEnv())
	if err == nil || !strings.Contains(err.Error(), "temporary restore failure") {
		t.Fatalf("error = %v", err)
	}
}

func TestRunExporterSessionEmptySubscription(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "SBER")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	catalog := Catalog{Securities: []Security{{
		SecID: 1, Active: true, SecCode: "SBER", Board: "MCT",
	}}}
	session := &catalogSession{catalog: catalog, subscribed: make(chan Subscription, 1)}
	err := runExporterSession(context.Background(), session, exportConfigFromEnv())
	if err == nil || !strings.Contains(err.Error(), "catalog is not ready") {
		t.Fatalf("error = %v", err)
	}
}

func TestCheckSecuritiesInfo(t *testing.T) {
	cases := []struct {
		requested, failed int
		wantErr           bool
	}{
		{requested: 0, failed: 0},
		{requested: 4071, failed: 0},
		{requested: 4071, failed: 1},
		{requested: 4075, failed: 4030, wantErr: true}, // 2026-11-01 05:54 МСК
		{requested: 2, failed: 1},
	}
	for _, tc := range cases {
		err := checkSecuritiesInfo(tc.requested, tc.failed)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkSecuritiesInfo(%d, %d) = %v, wantErr %v", tc.requested, tc.failed, err, tc.wantErr)
		}
	}
}

func TestCheckSubscriptions(t *testing.T) {
	cases := []struct {
		catalog, trades, quotes int
		wantErr                 bool
	}{
		{catalog: 30000, trades: 105, quotes: 105},
		{catalog: 30000, trades: 105, quotes: 0},
		{catalog: 30000, trades: 0, quotes: 3},
		{catalog: 1200, trades: 0, quotes: 0, wantErr: true}, // 2026-11-03 05:54 МСК
	}
	for _, tc := range cases {
		err := checkSubscriptions(tc.catalog, tc.trades, tc.quotes)
		if (err != nil) != tc.wantErr {
			t.Errorf("checkSubscriptions(%d, %d, %d) = %v, wantErr %v", tc.catalog, tc.trades, tc.quotes, err, tc.wantErr)
		}
	}
}

func TestRunExporterSessionSubscribesOrderbookOnly(t *testing.T) {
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
	catalog := Catalog{Securities: []Security{
		{SecID: 10, Active: true, SecCode: "TQCB1", Board: "TQCB", SecType: "BOND"},
		{SecID: 15, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
	}}
	session := &catalogSession{catalog: catalog, subscribed: make(chan Subscription, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, cfg) }()

	select {
	case sub := <-session.subscribed:
		if len(sub.AllTrades) != 0 || len(sub.Quotations) != 0 {
			t.Fatalf("orderbook-only subscription has other feeds: %+v", sub)
		}
		if len(sub.Quotes) != 1 || sub.Quotes[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
			t.Fatalf("subscription quotes = %+v", sub.Quotes)
		}
	case <-time.After(time.Second):
		cancel()
		t.Fatal("orderbook subscription was not sent")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestRunExporterReloadsOrderbookUniverseOnReconnect(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	path := filepath.Join(t.TempDir(), "orderbook.txt")
	if err := os.WriteFile(path, []byte("TQCB:TQCB1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)

	catalog := Catalog{Securities: []Security{
		{SecID: 10, Active: true, SecCode: "TQCB1", Board: "TQCB", SecType: "BOND"},
		{SecID: 11, Active: true, SecCode: "TQCB2", Board: "TQCB", SecType: "BOND"},
	}}
	firstSub := make(chan Subscription, 1)
	secondSub := make(chan Subscription, 1)
	provider := &fakeProvider{factory: func(attempt int) (Session, error) {
		if attempt == 1 {
			return &reloadCatalogSession{
				catalogSession: catalogSession{catalog: catalog, subscribed: firstSub},
				run: func(context.Context) error {
					if err := os.WriteFile(path, []byte("TQCB:TQCB2\n"), 0o644); err != nil {
						return err
					}
					return errors.New("session failed")
				},
			}, nil
		}
		return &reloadCatalogSession{
			catalogSession: catalogSession{catalog: catalog, subscribed: secondSub},
			run:            func(context.Context) error { return nil },
		}, nil
	}}
	loader := newConfigLoader(loadExportConfig)
	err := runExporterWithConfigLoader(context.Background(), provider, loader.Load, reconnectConfig{
		RetryMin:           time.Millisecond,
		RetryMax:           2 * time.Millisecond,
		SessionStableAfter: time.Hour,
	})
	if err != nil {
		t.Fatal(err)
	}
	first := <-firstSub
	if len(first.Quotes) != 1 || first.Quotes[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("first quotes = %+v", first.Quotes)
	}
	second := <-secondSub
	if len(second.Quotes) != 1 || second.Quotes[0] != (Symbol{Board: "TQCB", SecCode: "TQCB2"}) {
		t.Fatalf("second quotes = %+v", second.Quotes)
	}
}

func TestRunExporterFirstConfigErrorStopsStartup(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orderbook.txt")
	if err := os.WriteFile(path, []byte("TQCB:TQCB1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "ALL")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)

	provider := &fakeProvider{factory: func(int) (Session, error) {
		return &fakeSession{run: func(context.Context, func(Event) error) error { return nil }}, nil
	}}
	loader := newConfigLoader(loadExportConfig)
	err := runExporterWithConfigLoader(context.Background(), provider, loader.Load, defaultReconnectConfig())
	if err == nil {
		t.Fatal("startup with conflicting L2 config must fail")
	}
	if !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_CODES") || !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_UNIVERSE_FILE") {
		t.Fatalf("error = %v, want L2 conflict", err)
	}
	if provider.opens != 0 {
		t.Fatalf("provider opened %d times despite config error", provider.opens)
	}
}

func TestRunExporterSessionFailsOrderbookZeroMatches(t *testing.T) {
	cases := []struct {
		name  string
		codes string
		cat   Catalog
	}{
		{
			name:  "ALL",
			codes: "ALL",
			cat: Catalog{Securities: []Security{
				{SecID: 10, Active: false, SecCode: "TQCBINACTIVE", Board: "TQCB", SecType: "BOND"},
			}},
		},
		{
			name:  "explicit",
			codes: "TQCB:MISSING",
			cat:   orderbookTestCatalog(),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			previousConnect := connect
			connect = &recordingConn{}
			defer func() { connect = previousConnect }()

			t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
			t.Setenv("EXPORT_ALL_TRADES", "TQCBINACTIVE,TQCB1")
			t.Setenv("EXPORT_UNIVERSE_FILE", "")
			t.Setenv("EXPORT_SEC_CODES", "")
			t.Setenv("EXPORT_SEC_INFO_NAMES", "")
			t.Setenv("EXPORT_ORDERBOOK_CODES", tc.codes)
			t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

			cfg, err := loadExportConfig()
			if err != nil {
				t.Fatal(err)
			}
			session := &catalogSession{catalog: tc.cat, subscribed: make(chan Subscription, 1)}
			ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
			defer cancel()
			err = runExporterSession(ctx, session, cfg)
			if err == nil || !strings.Contains(err.Error(), "orderbook") {
				t.Fatalf("error = %v, want orderbook zero-match failure", err)
			}
			if session.subscribedN != 0 {
				t.Fatalf("subscribe calls = %d, want 0 after orderbook mismatch", session.subscribedN)
			}
		})
	}
}

func TestRunExporterSessionOrderbookAllGateBeforeSubscribe(t *testing.T) {
	previousConnect := connect
	connect = &recordingConn{}
	defer func() { connect = previousConnect }()

	// Invalid boards are rejected before any Subscribe (direct config path).
	invalid := exportConfig{Boards: []string{"TQBR", "TQCB", "TQOB", "TQOY", "FUT"}, OrderbookAll: true}
	session := &catalogSession{catalog: orderbookTestCatalog(), subscribed: make(chan Subscription, 1)}
	err := runExporterSession(context.Background(), session, invalid)
	if err == nil || !strings.Contains(err.Error(), "EXPORT_SEC_BOARDS") || !strings.Contains(err.Error(), "TQCB,TQOB,TQOY") {
		t.Fatalf("error = %v, want EXPORT_SEC_BOARDS gate before subscribe", err)
	}
	if session.subscribedN != 0 {
		t.Fatalf("subscribe calls = %d, want 0 after rejected orderbook ALL boards", session.subscribedN)
	}

	// Research triple in any order is accepted and logs resolved boards/count
	// before subscription.
	hook := logtest.NewGlobal()
	defer hook.Reset()
	valid := exportConfig{Boards: []string{"TQOY", "TQCB", "TQOB"}, OrderbookAll: true}
	session = &catalogSession{catalog: orderbookTestCatalog(), subscribed: make(chan Subscription, 1)}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- runExporterSession(ctx, session, valid) }()
	select {
	case sub := <-session.subscribed:
		if len(sub.Quotes) != 4 {
			cancel()
			t.Fatalf("subscription quotes = %+v, want 4 research-triple quotes", sub.Quotes)
		}
	case <-time.After(time.Second):
		cancel()
		t.Fatal("orderbook ALL subscription was not sent")
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	var messages []string
	for _, entry := range hook.AllEntries() {
		messages = append(messages, entry.Message)
		if strings.Contains(entry.Message, "TRANSAQ orderbook ALL resolved") {
			for _, want := range []string{"boards=TQOY,TQCB,TQOB (3)", "symbols=4", "catalog=9"} {
				if !strings.Contains(entry.Message, want) {
					t.Fatalf("resolved orderbook log = %q, want %q; logs=%q", entry.Message, want, messages)
				}
			}
			return
		}
	}
	t.Fatalf("resolved boards/count log not emitted; logs=%q", messages)
}

func TestRunExporterOrderbookAllBadBoardsStopsBeforeOpen(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,TQCB,FUT")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")

	provider := &fakeProvider{factory: func(int) (Session, error) {
		return &fakeSession{run: func(context.Context, func(Event) error) error { return nil }}, nil
	}}
	loader := newConfigLoader(loadExportConfig)
	err := runExporterWithConfigLoader(context.Background(), provider, loader.Load, defaultReconnectConfig())
	if err == nil || !strings.Contains(err.Error(), "EXPORT_SEC_BOARDS") {
		t.Fatalf("startup error = %v, want orderbook ALL board gate", err)
	}
	if provider.opens != 0 {
		t.Fatalf("provider opened %d times despite rejected orderbook ALL boards", provider.opens)
	}
}
