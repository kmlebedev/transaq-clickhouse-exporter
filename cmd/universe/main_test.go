package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestNearestFutures(t *testing.T) {
	forts := block{
		Columns: []string{"SECID", "ASSETCODE", "LASTTRADEDATE"},
		Data: [][]any{
			{"MXU6", "MIX", "2026-09-17"}, // истёк
			{"MXZ6", "MIX", "2026-12-17"},
			{"MXH7", "MIX", "2027-03-18"},
			{"MXM7", "MIX", "2027-06-17"},
			{"RIH7", "RTS", "2027-03-18"},
			{"RIZ6", "RTS", "2026-12-17"},
			{"RIF7", "RTS", "2027-01-21"}, // месячный, не квартальный
			{"MMZ6", "MXI", "2026-12-17"},
			{"MMH7", "MXI", "2027-03-18"},
			{"MXZ6MXH7", "MIX", "2026-12-17"}, // календарный спред
			{"SiZ6", "Si", "2026-12-17"},      // чужой актив
			{"IMOEXF", "IMOEX", "2100-01-01"}, // вечный задаётся отдельно
		},
	}
	today := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)
	got, err := nearestFutures(forts, []string{"MIX", "RTS", "MXI"}, today, 2)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"MXZ6", "MXH7", "RIZ6", "RIH7", "MMZ6", "MMH7"}
	if !slices.Equal(got, want) {
		t.Fatalf("nearestFutures = %v, want %v", got, want)
	}
}

func TestNearestFuturesExpiryDayStillTrades(t *testing.T) {
	forts := block{
		Columns: []string{"SECID", "ASSETCODE", "LASTTRADEDATE"},
		Data: [][]any{
			{"MXZ6", "MIX", "2026-12-17"},
			{"MXH7", "MIX", "2027-03-18"},
			{"MXM7", "MIX", "2027-06-17"},
		},
	}
	today := time.Date(2026, 12, 17, 0, 0, 0, 0, time.UTC)
	got, err := nearestFutures(forts, []string{"MIX"}, today, 2)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"MXZ6", "MXH7"}; !slices.Equal(got, want) {
		t.Fatalf("nearestFutures = %v, want %v", got, want)
	}
}

func TestNearestFuturesMissingAsset(t *testing.T) {
	forts := block{
		Columns: []string{"SECID", "ASSETCODE", "LASTTRADEDATE"},
		Data:    [][]any{{"MXZ6", "MIX", "2026-12-17"}},
	}
	today := time.Date(2026, 11, 3, 0, 0, 0, 0, time.UTC)
	if _, err := nearestFutures(forts, []string{"MIX", "RTS"}, today, 1); err == nil {
		t.Fatal("want error when an asset has no live contract")
	}
}

func TestSelectLiquidShares(t *testing.T) {
	rows := []issRow{
		{SecID: "SBER", Status: "A", SecType: "1", Turnover: 100},
		{SecID: "SBERP", Status: "A", SecType: "2", Turnover: 50},
		{SecID: "GAZP", Status: "A", SecType: "1", Turnover: 200},
		{SecID: "AKMM", Status: "A", SecType: "J", Turnover: 500}, // фонд
		{SecID: "OLD", Status: "I", SecType: "1", Turnover: 900},  // неактивна
		{SecID: "ZERO", Status: "A", SecType: "1", Turnover: 0},   // нет оборота
	}
	got := selectLiquidShares(rows, 2, nil)
	want := []string{"GAZP", "SBER"}
	if !slices.Equal(got, want) {
		t.Fatalf("selectLiquidShares = %v, want %v", got, want)
	}
}

func TestSelectMoneyMarketFunds(t *testing.T) {
	rows := []issRow{
		{SecID: "AKMM", Status: "A", SecType: "J", ShortName: "AKMM ETF", SecName: "БПИФ Альфа Денежный рынок", Turnover: 500},
		{SecID: "LQDT", Status: "A", SecType: "J", ShortName: "LQDT ETF", SecName: "БПИФ Ликвидность УК ВИМ", Turnover: 300},
		{SecID: "SBMM", Status: "A", SecType: "J", ShortName: "SBMM ETF", SecName: "БПИФ Первая Сберегательный", Turnover: 400},
		{SecID: "SBCN", Status: "A", SecType: "J", ShortName: "SBCN ETF", SecName: "БПИФ Первая Сберегат. в юанях", Turnover: 900},
		{SecID: "TGLD", Status: "A", SecType: "J", ShortName: "TGLD ETF", SecName: "БПИФ Т-Капитал ЗОЛОТО", Turnover: 800},
		{SecID: "BOND", Status: "A", SecType: "J", ShortName: "BOND ETF", SecName: "БПИФ Облигации", Turnover: 700},
		{SecID: "CASH", Status: "A", SecType: "J", ShortName: "CASH ETF", SecName: "ААА БПИФ Ежедневный процент", Turnover: 100},
	}
	got := selectMoneyMarketFunds(rows, 3, nil)
	want := []string{"AKMM", "SBMM", "LQDT"}
	if !slices.Equal(got, want) {
		t.Fatalf("selectMoneyMarketFunds = %v, want %v", got, want)
	}
}

func TestBondSelection(t *testing.T) {
	rows := []issRow{
		{SecID: "SU1", Status: "A", Turnover: 0},
		{SecID: "SU2", Status: "A", Turnover: 10},
		{SecID: "SU3", Status: "I", Turnover: 1000},
		{SecID: "SU4", Status: "A", Turnover: 50},
	}
	if got, want := activeBondCodes(rows), []string{"SU1", "SU2", "SU4"}; !slices.Equal(got, want) {
		t.Fatalf("activeBondCodes = %v, want %v", got, want)
	}
	if got, want := selectLiquidBonds(rows, 2, nil), []string{"SU4", "SU2"}; !slices.Equal(got, want) {
		t.Fatalf("selectLiquidBonds = %v, want %v", got, want)
	}
}

func TestSelectOtherFutures(t *testing.T) {
	rows := []issRow{
		{SecID: "SiZ6", AssetCode: "Si", LastTradeDate: "2026-12-17", Turnover: 100},
		{SecID: "SiH7", AssetCode: "Si", LastTradeDate: "2027-03-18", Turnover: 20},
		{SecID: "SiM7", AssetCode: "Si", LastTradeDate: "2027-06-17", Turnover: 10},
		{SecID: "SiZ6SiH7", AssetCode: "Si", LastTradeDate: "2026-12-17", Turnover: 999}, // спред
		{SecID: "CRZ6", AssetCode: "CNY", LastTradeDate: "2026-12-17", Turnover: 80},
		{SecID: "CRH7", AssetCode: "CNY", LastTradeDate: "2027-03-18", Turnover: 5},
		{SecID: "MXZ6", AssetCode: "MIX", LastTradeDate: "2026-12-17", Turnover: 1000}, // индексный
		{SecID: "NGZ6", AssetCode: "NG", LastTradeDate: "2026-12-01", Turnover: 900},   // истёк
	}
	today := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	got, err := selectOtherFutures(rows, []string{"MIX", "RTS", "MXI", "IMOEX"}, today, 2, 2, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"CRH7", "CRZ6", "SiH7", "SiZ6"}
	if !slices.Equal(got, want) {
		t.Fatalf("selectOtherFutures = %v, want %v", got, want)
	}
}

func TestJoinBoardRows(t *testing.T) {
	payload := boardPayload{
		Securities: block{
			Columns: []string{"SECID", "SHORTNAME", "SECNAME", "STATUS", "SECTYPE"},
			Data: [][]any{
				{"AKMM", "AKMM ETF", "БПИФ Альфа Денежный рынок", "A", "J"},
				{"SBER", "Сбербанк", "Сбербанк", "A", "1"},
			},
		},
		Marketdata: block{
			Columns: []string{"SECID", "VALTODAY_RUR", "VALTODAY", "NUMTRADES"},
			Data: [][]any{
				{"AKMM", 500.0, 1.0, 10.0},
				{"SBER", nil, 200.0, 20.0},
			},
		},
	}
	rows, err := joinBoardRows(payload, "TQBR")
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 2 {
		t.Fatalf("rows = %d, want 2", len(rows))
	}
	if rows[0].SecID != "AKMM" || rows[0].Turnover != 500 {
		t.Fatalf("AKMM row = %+v", rows[0])
	}
	if rows[1].Turnover != 200 || rows[1].NumTrades != 20 {
		t.Fatalf("SBER row = %+v", rows[1])
	}
}

func TestWriteUniverseAtomic(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "nested", "universe.txt")
	codes := []string{"AKMM", "SBER", "SU26238RMFS9"}
	if err := writeUniverse(path, codes); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if got, want := string(data), strings.Join(codes, "\n")+"\n"; got != want {
		t.Fatalf("file = %q, want %q", got, want)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if info.Mode().Perm() != 0o644 {
		t.Fatalf("mode = %o, want 644", info.Mode().Perm())
	}
	if err := writeUniverse(path, nil); err == nil {
		t.Fatal("want error for empty universe")
	}
	after, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if string(after) != string(data) {
		t.Fatal("existing universe was changed by a failed write")
	}
}

func TestReadUniverseSkipsComments(t *testing.T) {
	path := filepath.Join(t.TempDir(), "universe.txt")
	if err := os.WriteFile(path, []byte("# header\nSBER\n\n  GAZP  \n# footer\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	got, err := readUniverse(path)
	if err != nil {
		t.Fatal(err)
	}
	if want := []string{"SBER", "GAZP"}; !slices.Equal(got, want) {
		t.Fatalf("readUniverse = %v, want %v", got, want)
	}
}

func TestMoexRootCAsIncludeEmbeddedCerts(t *testing.T) {
	t.Setenv("MOEX_CA_BUNDLE", "")
	roots, err := moexRootCAs()
	if err != nil {
		t.Fatal(err)
	}
	if roots == nil {
		t.Fatal("root pool is nil")
	}
}

func TestSelectionHysteresisKeepsOldBoundaryCode(t *testing.T) {
	rows := []issRow{
		{SecID: "A", Status: "A", SecType: "1", Turnover: 100},
		{SecID: "B", Status: "A", SecType: "1", Turnover: 90},
		{SecID: "C", Status: "A", SecType: "1", Turnover: 80},
		{SecID: "D", Status: "A", SecType: "1", Turnover: 70},
	}
	got := selectLiquidShares(rows, 2, map[string]struct{}{"C": {}, "D": {}})
	want := []string{"A", "B", "C"}
	if !slices.Equal(got, want) {
		t.Fatalf("selectLiquidShares with hysteresis = %v, want %v", got, want)
	}
}

func TestSelectOtherFuturesHysteresisKeepsOldAsset(t *testing.T) {
	rows := []issRow{
		{SecID: "SiZ6", AssetCode: "Si", LastTradeDate: "2026-12-17", Turnover: 300},
		{SecID: "CRZ6", AssetCode: "CNY", LastTradeDate: "2026-12-17", Turnover: 200},
		{SecID: "GDZ6", AssetCode: "GOLD", LastTradeDate: "2026-12-18", Turnover: 100},
		{SecID: "NGZ6", AssetCode: "NG", LastTradeDate: "2026-12-29", Turnover: 50},
	}
	today := time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC)
	got, err := selectOtherFutures(rows, nil, today, 2, 2, map[string]struct{}{"GDZ6": {}})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{"CRZ6", "GDZ6", "SiZ6"}
	if !slices.Equal(got, want) {
		t.Fatalf("selectOtherFutures with hysteresis = %v, want %v", got, want)
	}
}

func TestGetJSONRetriesTransientStatus(t *testing.T) {
	attempts := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		attempts++
		if attempts < 3 {
			http.Error(w, "busy", http.StatusInternalServerError)
			return
		}
		_, _ = w.Write([]byte(`{"ok":true}`))
	}))
	defer server.Close()
	client := &httpClient{client: server.Client(), retryDelay: time.Millisecond}
	var payload struct {
		OK bool `json:"ok"`
	}
	if err := client.getJSON(server.URL, &payload); err != nil {
		t.Fatal(err)
	}
	if !payload.OK || attempts != 3 {
		t.Fatalf("payload=%+v attempts=%d, want ok and 3 attempts", payload, attempts)
	}
}

func TestUpdateChangedMarker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "changed")
	if err := updateChangedMarker(path, true); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); err != nil {
		t.Fatalf("marker was not created: %v", err)
	}
	if err := updateChangedMarker(path, false); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("marker was not removed: %v", err)
	}
	if err := updateChangedMarker(path, false); err != nil {
		t.Fatalf("removing missing marker must be a no-op: %v", err)
	}
}
