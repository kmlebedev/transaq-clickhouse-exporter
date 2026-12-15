package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	logtest "github.com/sirupsen/logrus/hooks/test"

	tcClient "github.com/kmlebedev/txmlconnector/client"
	"github.com/kmlebedev/txmlconnector/client/commands"
	pb "github.com/kmlebedev/txmlconnector/proto"
	"google.golang.org/grpc"
)

type fakeConnectServiceClient struct {
	mu           sync.Mutex
	commands     []string
	onCommand    func(string)
	failContains string
}

func newFakeConnectServiceClient() *fakeConnectServiceClient {
	return &fakeConnectServiceClient{}
}

func (fake *fakeConnectServiceClient) FetchResponseData(
	context.Context,
	*pb.DataRequest,
	...grpc.CallOption,
) (grpc.ServerStreamingClient[pb.DataResponse], error) {
	return nil, errors.New("not implemented by test fake")
}

func (fake *fakeConnectServiceClient) SendCommand(
	_ context.Context,
	request *pb.SendCommandRequest,
	_ ...grpc.CallOption,
) (*pb.SendCommandResponse, error) {
	message := request.GetMessage()
	fake.mu.Lock()
	fake.commands = append(fake.commands, message)
	onCommand := fake.onCommand
	failContains := fake.failContains
	fake.mu.Unlock()
	if onCommand != nil {
		onCommand(message)
	}
	if failContains != "" && strings.Contains(message, failContains) {
		return &pb.SendCommandResponse{
			Message: `<result success="false"><message>'secid' or 'seccode' and 'market' elements not found</message></result>`,
		}, nil
	}
	return &pb.SendCommandResponse{Message: `<result success="true"/>`}, nil
}

func (fake *fakeConnectServiceClient) lastCommand() string {
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.commands) == 0 {
		return ""
	}
	return fake.commands[len(fake.commands)-1]
}

func newTestTCClient(rpc pb.ConnectServiceClient) *tcClient.TCClient {
	return &tcClient.TCClient{
		Client:           rpc,
		AllTradesChan:    make(chan commands.AllTrades, 16),
		QuotesChan:       make(chan commands.Quotes, 16),
		SecInfoChan:      make(chan commands.SecInfo, 16),
		SecInfoUpdChan:   make(chan commands.SecInfoUpd, 16),
		ServerStatusChan: make(chan commands.ServerStatus, 8),
		ShutdownChannel:  make(chan bool, 1),
		ResponseChannel:  make(chan string, 16),
	}
}

func newGRPCTestProvider(t *testing.T, client *tcClient.TCClient) Provider {
	t.Helper()
	previous := newGRPCClient
	newGRPCClient = func(tcClient.Options) (*tcClient.TCClient, error) {
		return client, nil
	}
	t.Cleanup(func() { newGRPCClient = previous })
	return &grpcProvider{}
}

func readyGRPCClient(rpc pb.ConnectServiceClient) *tcClient.TCClient {
	client := newTestTCClient(rpc)
	client.Data.Securities = commands.Securities{Items: []commands.Security{
		{SecId: 1, Active: "true", SecCode: "SBER", Board: "TQBR", Market: 1},
	}}
	client.Data.CandleKinds = commands.CandleKinds{Items: []commands.CandleKind{
		{ID: 1, Period: 60, Name: "1 мин"},
	}}
	client.ServerStatusChan <- commands.ServerStatus{Connected: "true"}
	return client
}

func TestGRPCProviderOpenBuildsCatalog(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := readyGRPCClient(rpc)
	provider := newGRPCTestProvider(t, client)

	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	catalog := session.(CatalogSource).Catalog()
	if len(catalog.Securities) != 1 || catalog.Securities[0].SecCode != "SBER" || !catalog.Securities[0].Active {
		t.Fatalf("catalog = %+v", catalog.Securities)
	}
	if len(catalog.CandleKinds) != 1 || catalog.CandleKinds[0].ID != 1 {
		t.Fatalf("candle kinds = %+v", catalog.CandleKinds)
	}
}

func TestGRPCProviderOpenTerminalDisconnect(t *testing.T) {
	client := newTestTCClient(newFakeConnectServiceClient())
	client.ServerStatusChan <- commands.ServerStatus{Connected: "error", Message: "denied"}
	provider := newGRPCTestProvider(t, client)

	_, err := provider.Open(context.Background())
	if err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("error = %v", err)
	}
}

func TestGRPCProviderOpenEmptyCatalog(t *testing.T) {
	client := newTestTCClient(newFakeConnectServiceClient())
	client.ServerStatusChan <- commands.ServerStatus{Connected: "true"}
	provider := newGRPCTestProvider(t, client)

	_, err := provider.Open(context.Background())
	if err == nil || !strings.Contains(err.Error(), "catalog is empty") {
		t.Fatalf("error = %v", err)
	}
}

func TestGRPCSessionRunReturnsOnTerminalDisconnect(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	client.ServerStatusChan <- commands.ServerStatus{Connected: "false"}
	err = session.Run(context.Background(), func(Event) error { return nil })
	if err == nil || !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("Run error = %v", err)
	}
}

func TestGRPCSessionRunReturnsWhenStreamCloses(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	client.ShutdownChannel <- true
	err = session.Run(context.Background(), func(Event) error { return nil })
	if !errors.Is(err, errResponseStreamClosed) {
		t.Fatalf("Run error = %v", err)
	}
}

func TestGRPCSessionSubscribeSendsSymbols(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := readyGRPCClient(rpc)
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	err = session.(Subscriber).Subscribe(context.Background(), Subscription{
		AllTrades:  []Symbol{{Board: "TQBR", SecCode: "SBER"}},
		Quotations: []Symbol{{Board: "TQBR", SecCode: "SBER"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	commands := grpcCommands(rpc)
	if len(commands) != 2 {
		t.Fatalf("subscribe commands = %d, want 2 (alltrades + quotations): %q", len(commands), commands)
	}
	if !strings.Contains(commands[0], `id="subscribe"`) || !strings.Contains(commands[0], "<alltrades>") ||
		!strings.Contains(commands[0], "<secid>1</secid>") {
		t.Fatalf("alltrades subscribe command = %q", commands[0])
	}
	if !strings.Contains(commands[1], `id="subscribe"`) || !strings.Contains(commands[1], "<quotations>") ||
		!strings.Contains(commands[1], "<secid>1</secid>") || strings.Contains(commands[1], "<alltrades>") {
		t.Fatalf("quotations subscribe command = %q", commands[1])
	}
}

func TestGRPCSessionSecuritiesInfoIsolatesFailures(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := newTestTCClient(rpc)
	client.Data.Securities = commands.Securities{Items: []commands.Security{
		{SecId: 1, Active: "true", SecCode: "SBER", Board: "TQBR", Market: 1},
		{SecId: 2, Active: "true", SecCode: "GAZP", Board: "TQBR", Market: 1},
	}}
	client.ServerStatusChan <- commands.ServerStatus{Connected: "true"}
	rpc.failContains = "<secid>2</secid>"
	rpc.onCommand = func(message string) {
		if strings.Contains(message, `id="get_securities_info"`) && strings.Contains(message, "<secid>1</secid>") {
			client.SecInfoChan <- commands.SecInfo{SecId: 1, SecCode: "SBER", FaceValue: 1000}
		}
	}
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	infos, failed, err := session.(SecuritiesInfoSource).SecuritiesInfo(context.Background(), []Symbol{
		{Board: "TQBR", SecCode: "SBER"},
		{Board: "TQBR", SecCode: "GAZP"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(infos) != 1 || infos[0].SecID != 1 || infos[0].FaceValue != 1000 {
		t.Fatalf("infos = %+v", infos)
	}
	if failed != 1 {
		t.Fatalf("failed = %d, want 1", failed)
	}
}

func TestGRPCSessionHistoryWaitsForCandles(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := readyGRPCClient(rpc)
	rpc.onCommand = func(message string) {
		if !strings.Contains(message, `id="gethistorydata"`) {
			return
		}
		client.Data.Candles = commands.Candles{
			SecId: 1, Board: "TQBR", SecCode: "SBER", Period: 1, Status: 1,
			Items: []commands.Candle{{Date: "14.08.2026 12:00:00", Open: 1, Close: 2, High: 3, Low: 0.5, Volume: 10}},
		}
		client.ResponseChannel <- "candles"
	}
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	candles, err := session.(HistorySource).History(context.Background(), HistoryRequest{
		Symbol: Symbol{Board: "TQBR", SecCode: "SBER"},
		Period: 1,
		Count:  10,
		Reset:  true,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(candles) != 1 {
		t.Fatalf("candles = %+v", candles)
	}
	want := time.Date(2026, time.August, 14, 12, 0, 0, 0, moscowLocation)
	if !candles[0].Time.Equal(want) || candles[0].Close != 2 || candles[0].Volume != 10 {
		t.Fatalf("candle = %+v", candles[0])
	}
}

func TestGRPCSessionPositions(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	client.Data.Positions = &commands.Positions{SecPositions: []commands.SecPosition{
		{SecId: 1, SecCode: "SBER"},
	}}
	client.ResponseChannel <- "positions"

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		positions := session.(PositionSource).Positions()
		if len(positions) == 1 && positions[0] == (Symbol{Board: "TQBR", SecCode: "SBER"}) {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatalf("positions = %+v", session.(PositionSource).Positions())
}

func TestGRPCSessionPushesMarketData(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	client.AllTradesChan <- commands.AllTrades{Items: []commands.Trade{{
		SecId: 1, SecCode: "SBER", Board: "TQBR", TradeNo: 1,
		Time: "14.08.2026 12:00:00", Price: 100, Quantity: 2, BuySell: "B",
	}}}
	client.QuotesChan <- commands.Quotes{Items: []commands.Quote{{
		SecId: 1, SecCode: "SBER", Board: "TQBR", Price: 100, Buy: 1,
	}}}
	client.Data.Quotations = commands.Quotations{Items: []commands.Quotation{{
		SecId: 1, SecCode: "SBER", Board: "TQBR", Time: "12:00:00", Last: 100, Quantity: 2,
	}}}
	client.ResponseChannel <- "quotations"

	ctx, cancel := context.WithCancel(context.Background())
	events := make(chan Event, 3)
	go func() {
		_ = session.Run(ctx, func(event Event) error {
			events <- event
			return nil
		})
	}()

	seen := map[string]bool{}
	deadline := time.After(2 * time.Second)
	for len(seen) < 3 {
		select {
		case event := <-events:
			switch event.(type) {
			case TradeEvent:
				seen["trade"] = true
			case QuotesEvent:
				seen["quotes"] = true
			case QuotationEvent:
				seen["quotation"] = true
			}
		case <-deadline:
			t.Fatalf("events = %+v", seen)
		}
	}
	cancel()
}

func TestGRPCSessionConsumesPortfolioUpdates(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := newTestTCClient(rpc)
	session := newGRPCSession(client)
	updates := make(chan tcClient.PortfolioUpdate, 1)
	session.startWithUpdates(updates)
	defer session.Close()

	updates <- tcClient.PortfolioUpdate{
		Kind: tcClient.UpdateSecurities,
		Securities: &commands.Securities{Items: []commands.Security{{
			SecId: 1, Active: "true", SecCode: "SBER", Board: "TQBR",
		}}},
	}

	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		catalog := session.Catalog()
		if len(catalog.Securities) == 1 {
			if catalog.Securities[0].SecCode != "SBER" {
				t.Fatalf("catalog = %+v", catalog.Securities)
			}
			if err := session.Subscribe(context.Background(), Subscription{
				AllTrades: []Symbol{{Board: "TQBR", SecCode: "SBER"}},
			}); err != nil {
				t.Fatalf("subscribe after catalog update: %v", err)
			}
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("каталог из PortfolioUpdates не собран")
}

func TestGRPCSessionSubscribeSendsQuotes(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	client := readyGRPCClient(rpc)
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	if err := session.(Subscriber).Subscribe(context.Background(), Subscription{
		Quotes: []Symbol{{Board: "TQBR", SecCode: "SBER"}},
	}); err != nil {
		t.Fatal(err)
	}
	command := rpc.lastCommand()
	if !strings.Contains(command, `id="subscribe"`) || !strings.Contains(command, "<quotes>") ||
		!strings.Contains(command, "<secid>1</secid>") {
		t.Fatalf("quotes subscribe command = %q", command)
	}
}

func TestGRPCSessionQuotesIdentityMetadataAndUnknownDropped(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer session.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan Event, 32)
	go func() {
		_ = session.Run(ctx, func(event Event) error {
			events <- event
			return nil
		})
	}()

	send := func(secID int, board, code string) {
		client.QuotesChan <- commands.Quotes{Items: []commands.Quote{{
			SecId: secID, Board: board, SecCode: code, Price: 100, Buy: 1,
		}}}
	}
	var got []QuotesEvent
	waitQuotes := func(n int) []QuotesEvent {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for len(got) < n {
			select {
			case event := <-events:
				if quotes, ok := event.(QuotesEvent); ok {
					got = append(got, quotes)
				}
			case <-deadline:
				t.Fatalf("quotes events = %d, want %d: %+v", len(got), n, got)
			}
		}
		return got
	}

	// Catalog identity must win over conflicting fields in the callback.
	send(1, "TQBR", "WRONG")
	waitQuotes(1)
	send(1, "TQBR", "WRONG")
	waitQuotes(2)
	// Unknown secid without identity must not emit an empty-key event.
	send(999, "", "")
	// The next known quote proves the unknown callback did not emit or stall.
	send(1, "TQBR", "SBER")
	waitQuotes(3)
	time.Sleep(30 * time.Millisecond)
	select {
	case event := <-events:
		if quotes, ok := event.(QuotesEvent); ok {
			t.Fatalf("extra quotes event: %+v", quotes)
		}
	default:
	}

	sessionID := got[0].SessionID
	if !validUUID4(sessionID) {
		t.Fatalf("session_id = %q, want UUID v4", sessionID)
	}
	for i, event := range got {
		if event.SessionID != sessionID {
			t.Fatalf("event %d session_id = %q, want %q", i, event.SessionID, sessionID)
		}
		if event.Seq != uint64(i+1) {
			t.Fatalf("event %d seq = %d, want %d", i, event.Seq, i+1)
		}
		if event.Board != "TQBR" || event.SecCode != "SBER" {
			t.Fatalf("event %d identity = %s:%s, want TQBR:SBER", i, event.Board, event.SecCode)
		}
		if event.ObservedAt.Location() != time.UTC || event.RecvTS.Location() != time.UTC {
			t.Fatalf("event %d timestamps not UTC: %v / %v", i, event.ObservedAt, event.RecvTS)
		}
		if event.ObservedAt.Nanosecond()%int(time.Millisecond) != 0 || event.RecvTS.Nanosecond()%int(time.Microsecond) != 0 {
			t.Fatalf("event %d timestamp precision: %v / %v", i, event.ObservedAt, event.RecvTS)
		}
		if len(event.Levels) != 1 || event.Levels[0].Price != 100 || event.Levels[0].Buy != 1 {
			t.Fatalf("event %d levels = %+v", i, event.Levels)
		}
	}
}

func TestGRPCLateCatalogKeepsIdentity(t *testing.T) {
	client := newTestTCClient(newFakeConnectServiceClient())
	session := newGRPCSession(client)
	session.addSecurities([]Security{{SecID: 1, Board: "TQBR", SecCode: "SBER"}})
	// Repeated/late catalog must not rewrite the stable identity of secid 1.
	session.addSecurities([]Security{{SecID: 1, Board: "TQOB", SecCode: "OTHER"}})
	// A new session-local secid for the same board:sec_code keeps that identity.
	session.addSecurities([]Security{{SecID: 2, Board: "TQBR", SecCode: "SBER"}})

	session.pushQuotes(commands.Quotes{Items: []commands.Quote{{SecId: 1, Board: "TQOB", SecCode: "OTHER", Price: 1, Buy: 1}}})
	session.pushQuotes(commands.Quotes{Items: []commands.Quote{{SecId: 2, Price: 2, Buy: 1}}})
	for i, wantSeq := range []uint64{1, 2} {
		event, ok := session.events.Pop(context.Background())
		if !ok {
			t.Fatal("quotes event missing")
		}
		quotes, ok := event.(QuotesEvent)
		if !ok || quotes.Seq != wantSeq || quotes.Board != "TQBR" || quotes.SecCode != "SBER" {
			t.Fatalf("event %d = %+v, want TQBR:SBER seq %d", i, event, wantSeq)
		}
	}
}

func addGRPCSecurities(session *grpcSession, count int) []Symbol {
	items := make([]Security, 0, count)
	symbols := make([]Symbol, 0, count)
	for i := 1; i <= count; i++ {
		code := fmt.Sprintf("B%04d", i)
		items = append(items, Security{SecID: i, Active: true, Board: "TQCB", SecCode: code})
		symbols = append(symbols, Symbol{Board: "TQCB", SecCode: code})
	}
	session.addSecurities(items)
	return symbols
}

func grpcCommands(rpc *fakeConnectServiceClient) []string {
	rpc.mu.Lock()
	defer rpc.mu.Unlock()
	return append([]string(nil), rpc.commands...)
}

func TestGRPCSessionSubscribeQuotesOneCommandPerSymbol(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	session := newGRPCSession(newTestTCClient(rpc))
	symbols := addGRPCSecurities(session, 3)
	if err := session.Subscribe(context.Background(), Subscription{Quotes: symbols}); err != nil {
		t.Fatal(err)
	}
	commands := grpcCommands(rpc)
	if len(commands) != 3 {
		t.Fatalf("commands = %d, want one legacy XML command per symbol: %q", len(commands), commands)
	}
	for i, command := range commands {
		if strings.Contains(command, "<alltrades>") {
			t.Fatalf("command %d = %q, must not carry an empty <alltrades> block", i, command)
		}
		if strings.Count(command, "<quotes>") != 1 || strings.Count(command, "<secid>") != 1 {
			t.Fatalf("command %d = %q, want one <quotes> block with one <secid>", i, command)
		}
		want := fmt.Sprintf("<secid>%d</secid>", i+1)
		if !strings.Contains(command, want) {
			t.Fatalf("command %d = %q, want %q", i, command, want)
		}
	}
}

func TestGRPCSessionSubscribeQuotationsOneCommandPerSymbol(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	session := newGRPCSession(newTestTCClient(rpc))
	symbols := addGRPCSecurities(session, 2)
	if err := session.Subscribe(context.Background(), Subscription{Quotations: symbols}); err != nil {
		t.Fatal(err)
	}
	commands := grpcCommands(rpc)
	if len(commands) != 2 {
		t.Fatalf("commands = %d, want one legacy XML command per symbol: %q", len(commands), commands)
	}
	for i, command := range commands {
		if strings.Contains(command, "<alltrades>") {
			t.Fatalf("command %d = %q, must not carry an empty <alltrades> block", i, command)
		}
		if strings.Count(command, "<quotations>") != 1 || strings.Count(command, "<secid>") != 1 {
			t.Fatalf("command %d = %q, want one <quotations> block with one <secid>", i, command)
		}
		want := fmt.Sprintf("<secid>%d</secid>", i+1)
		if !strings.Contains(command, want) {
			t.Fatalf("command %d = %q, want %q", i, command, want)
		}
	}
}

func TestGRPCSessionSubscribeAllTradesBatches(t *testing.T) {
	rpc := newFakeConnectServiceClient()
	session := newGRPCSession(newTestTCClient(rpc))
	symbols := addGRPCSecurities(session, 1001)
	if err := session.Subscribe(context.Background(), Subscription{AllTrades: symbols}); err != nil {
		t.Fatal(err)
	}
	commands := grpcCommands(rpc)
	if len(commands) != 3 {
		t.Fatalf("commands = %d, want 3 batches: %q", len(commands), commands)
	}
	wantSizes := []int{500, 500, 1}
	for i, command := range commands {
		if !strings.Contains(command, "<alltrades>") {
			t.Fatalf("command %d = %q, want <alltrades>", i, command)
		}
		if got := strings.Count(command, "<secid>"); got != wantSizes[i] {
			t.Fatalf("command %d secids = %d, want %d: %q", i, got, wantSizes[i], command)
		}
	}
}

func TestGRPCSessionSubscribeQuoteFailureStopsAndLogs(t *testing.T) {
	hook := logtest.NewGlobal()
	defer hook.Reset()
	rpc := newFakeConnectServiceClient()
	rpc.failContains = "<secid>2</secid>"
	session := newGRPCSession(newTestTCClient(rpc))
	symbols := addGRPCSecurities(session, 3)
	err := session.Subscribe(context.Background(), Subscription{Quotes: symbols})
	if err == nil {
		t.Fatal("want error for failed quotes command")
	}
	for _, want := range []string{"quotes", "symbol 2/3", "secid 2"} {
		if !strings.Contains(err.Error(), want) {
			t.Fatalf("error = %v, want %q", err, want)
		}
	}
	if commands := grpcCommands(rpc); len(commands) != 2 {
		t.Fatalf("commands = %d, want stop after failed symbol 2", len(commands))
	}
	found := false
	for _, entry := range hook.AllEntries() {
		if strings.Contains(entry.Message, "symbol 2/3") && strings.Contains(entry.Message, "one command per symbol") {
			found = true
		}
	}
	if !found {
		t.Fatal("failed legacy symbol log not found")
	}
}

func TestGRPCSessionQuotesYieldPresence(t *testing.T) {
	session := newGRPCSession(newTestTCClient(newFakeConnectServiceClient()))
	session.pushQuotes(commands.Quotes{Items: []commands.Quote{
		{SecId: 1, Board: "TQCB", SecCode: "BOND1", Price: 100, Yield: 0, Source: "MMBR", Buy: 5},
		{SecId: 1, Board: "TQCB", SecCode: "BOND1", Price: 101, Yield: 350, Sell: 7},
	}})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	event, ok := session.events.Pop(ctx)
	if !ok {
		t.Fatal("quotes event missing")
	}
	quotes, ok := event.(QuotesEvent)
	if !ok {
		t.Fatalf("event = %T", event)
	}
	if len(quotes.Levels) != 2 {
		t.Fatalf("levels = %+v", quotes.Levels)
	}
	if !quotes.Levels[0].YieldValid || quotes.Levels[0].Yield != 0 {
		t.Fatalf("gRPC zero yield presence = %+v", quotes.Levels[0])
	}
	if !quotes.Levels[1].YieldValid || quotes.Levels[1].Yield != 350 || quotes.Levels[1].Source != "" {
		t.Fatalf("gRPC yield = %+v", quotes.Levels[1])
	}
}

func TestGRPCSessionRecoverRotatesSessionAndResetsSeq(t *testing.T) {
	client := readyGRPCClient(newFakeConnectServiceClient())
	provider := newGRPCTestProvider(t, client)
	session, err := provider.Open(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	grpcSession := session.(*grpcSession)
	oldID := grpcSession.sessionID
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	events := make(chan Event, 64)
	go func() {
		_ = session.Run(ctx, func(event Event) error {
			events <- event
			return nil
		})
	}()
	sendQuotes := func(price float64) {
		client.QuotesChan <- commands.Quotes{Items: []commands.Quote{{
			SecId: 1, Board: "TQBR", SecCode: "SBER", Price: price, Buy: 1,
		}}}
	}
	waitQuotes := func() QuotesEvent {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case event := <-events:
				if quotes, ok := event.(QuotesEvent); ok {
					return quotes
				}
			case <-deadline:
				t.Fatal("quotes event timeout")
			}
		}
	}
	waitStatus := func(recover bool) StatusEvent {
		t.Helper()
		deadline := time.After(2 * time.Second)
		for {
			select {
			case event := <-events:
				if status, ok := event.(StatusEvent); ok && status.Recover == recover && status.Connected {
					return status
				}
			case <-deadline:
				t.Fatalf("status recover=%v timeout", recover)
			}
		}
	}
	sendQuotes(100)
	first := waitQuotes()
	if first.SessionID != oldID || first.Seq != 1 {
		t.Fatalf("first quotes = %+v, want old session seq 1", first)
	}
	client.ServerStatusChan <- commands.ServerStatus{Connected: "true", Recover: "true"}
	recoverStatus := waitStatus(true)
	if recoverStatus.SessionID != oldID {
		t.Fatalf("recover status session = %q, want old %q", recoverStatus.SessionID, oldID)
	}
	client.ServerStatusChan <- commands.ServerStatus{Connected: "true"}
	connected := waitStatus(false)
	if connected.SessionID == oldID || !validUUID4(connected.SessionID) {
		t.Fatalf("connected session = %q, want new UUID", connected.SessionID)
	}
	sendQuotes(101)
	second := waitQuotes()
	if second.SessionID != connected.SessionID || second.SessionID == oldID || second.Seq != 1 {
		t.Fatalf("second quotes = %+v, want new session seq 1", second)
	}
	cancel()
	_ = session.Close()
}
