package main

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	logtest "github.com/sirupsen/logrus/hooks/test"
)

func testCatalog() Catalog {
	return Catalog{
		Securities: []Security{
			{SecID: 1, Active: true, SecCode: "SBER", ShortName: "Сбербанк", Board: "TQBR", SecType: "SHARE"},
			{SecID: 2, Active: true, SecCode: "GAZP", ShortName: "Газпром", Board: "TQBR", SecType: "SHARE"},
			{SecID: 3, Active: true, SecCode: "SU26238RMFS9", ShortName: "ОФЗ-ПД 26238", Board: "TQOB", SecType: "BOND"},
			{SecID: 4, Active: true, SecCode: "MXZ6", ShortName: "MIX-12.26", Board: "FUT", SecType: "FUT"},
			{SecID: 5, Active: false, SecCode: "OLD", ShortName: "Погашенная", Board: "TQBR", SecType: "SHARE"},
			{SecID: 0, Active: true, SecCode: "NOSECID", ShortName: "Без secid", Board: "TQBR", SecType: "SHARE"},
			{SecID: 6, Active: true, SecCode: "TOOLONGSECCODE123", ShortName: "Длинный", Board: "TQBR", SecType: "SHARE"},
			{SecID: 7, Active: true, SecCode: "LQDT", ShortName: "Ликвидность", Board: "MCT", SecType: "SHARE"},
		},
		CandleKinds: []CandleKind{
			{ID: 1, Period: 60, Name: "1 мин"},
			{ID: 2, Period: 300, Name: "5 мин"},
			{ID: 7, Period: 86400, Name: "1 день"},
		},
	}
}

func baseExportConfig() exportConfig {
	return exportConfig{
		Boards:         []string{"TQBR", "TQOB", "FUT"},
		AllTradesCodes: map[string]struct{}{"SBER": {}, "SU26238RMFS9": {}, "MXZ6": {}},
	}
}

func TestBuildExportPlanSelectsFeeds(t *testing.T) {
	cfg := baseExportConfig()
	plan := buildExportPlan(testCatalog(), cfg)

	if got, want := len(plan.AllTrades), 3; got != want {
		t.Fatalf("alltrades = %d, want %d: %+v", got, want, plan.AllTrades)
	}
	if plan.AllTrades[0].SecCode != "SBER" || plan.AllTrades[1].SecCode != "SU26238RMFS9" {
		t.Fatalf("порядок alltrades: %+v", plan.AllTrades)
	}
	if len(plan.Quotations) != 0 {
		t.Fatalf("без EXPORT_SEC_CODES котировок быть не должно: %+v", plan.Quotations)
	}
	if len(plan.History) != 0 {
		t.Fatalf("без EXPORT_SEC_CODES истории быть не должно: %+v", plan.History)
	}

	// Только активные, с secid != 0 и коротким кодом; доска не важна.
	if got, want := len(plan.Securities), 5; got != want {
		t.Fatalf("securities = %d, want %d: %+v", got, want, plan.Securities)
	}
	for _, sec := range plan.Securities {
		if sec.SecID == 0 || !sec.Active || len(sec.SecCode) > 16 {
			t.Fatalf("в снимок попала невалидная бумага: %+v", sec)
		}
	}
}

func TestBuildExportPlanAllTradesAndPositions(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "positions,ALL")
	cfg := exportConfigFromEnv()
	plan := buildExportPlan(testCatalog(), cfg)

	if !cfg.Positions {
		t.Fatal("positions не распознан")
	}
	// ALL берёт все бумаги на доске ещё до проверки active: SBER, GAZP, OLD, NOSECID, TOOLONG.
	if got, want := len(plan.AllTrades), 5; got != want {
		t.Fatalf("alltrades = %d, want %d: %+v", got, want, plan.AllTrades)
	}
}

func TestBuildExportPlanQuotationsAndHistory(t *testing.T) {
	cfg := baseExportConfig()
	cfg.SecCodes = []string{"ALL"}
	cfg.PeriodSeconds = []string{"60", "86400"}
	cfg.CandleCount = 10

	catalog := testCatalog()
	plan := buildExportPlan(catalog, cfg)

	// MCT вне досок, OLD/NOSECID/TOOLONG отсеяны как неактивные/битые.
	if got, want := len(plan.Quotations), 4; got != want {
		t.Fatalf("quotations = %d, want %d: %+v", got, want, plan.Quotations)
	}
	// 4 бумаги × 2 периода.
	if got, want := len(plan.History), 8; got != want {
		t.Fatalf("history = %d, want %d: %+v", got, want, plan.History)
	}
	if plan.History[0].Kind.Period != 60 {
		t.Fatalf("фильтр EXPORT_PERIOD_SECONDS не применён: %+v", plan.History[:2])
	}
}

// Дневная история охватывает все активные бумаги досок экспорта (все
// облигации для расчёта доходности), а не только вселенную сделок, и не
// урезает обычную историю.
func TestBuildExportPlanDailyHistoryCoversBoards(t *testing.T) {
	cfg := baseExportConfig()
	cfg.SecCodes = []string{"ALL"}
	cfg.PeriodSeconds = []string{"60", "86400"}
	cfg.CandleCount = 10
	cfg.DailyHistory = true
	cfg.DailyHistoryCnt = 3
	cfg.AllTradesCodes = map[string]struct{}{"SBER": {}}

	plan := buildExportPlan(testCatalog(), cfg)
	var codes []string
	for _, security := range plan.DailyHistory {
		codes = append(codes, security.SecCode)
	}
	want := []string{"SBER", "GAZP", "SU26238RMFS9", "MXZ6"}
	if !slices.Equal(codes, want) {
		t.Fatalf("daily history = %v, want %v", codes, want)
	}
	if got, want := len(plan.History), 8; got != want {
		t.Fatalf("regular history = %d, want %d: %+v", got, want, plan.History)
	}

	cfg.DailyHistory = false
	if plan := buildExportPlan(testCatalog(), cfg); len(plan.DailyHistory) != 0 {
		t.Fatalf("daily history without EXPORT_DAILY_HISTORY: %+v", plan.DailyHistory)
	}
}

func TestBuildExportPlanCandleCountZeroDisablesHistory(t *testing.T) {
	cfg := baseExportConfig()
	cfg.SecCodes = []string{"ALL"}
	cfg.CandleCount = 0
	plan := buildExportPlan(testCatalog(), cfg)
	if len(plan.Quotations) != 4 {
		t.Fatalf("quotations = %d, want 4", len(plan.Quotations))
	}
	if len(plan.History) != 0 {
		t.Fatalf("при EXPORT_CANDLE_COUNT=0 истории быть не должно: %+v", plan.History)
	}
}

func TestBuildExportPlanSecInfo(t *testing.T) {
	cfg := baseExportConfig()
	cfg.SecInfoAll = true
	plan := buildExportPlan(testCatalog(), cfg)
	if got, want := len(plan.SecInfo), 1; got != want || plan.SecInfo[0].SecCode != "SU26238RMFS9" {
		t.Fatalf("sec_info = %+v, want только облигацию", plan.SecInfo)
	}

	cfg.SecInfoAll = false
	cfg.SecInfoNames = []string{"26238", "нет такой"}
	plan = buildExportPlan(testCatalog(), cfg)
	if got, want := len(plan.SecInfo), 1; got != want {
		t.Fatalf("sec_info по суффиксу = %+v", plan.SecInfo)
	}
}

func TestBuildExportPlanMatchingRules(t *testing.T) {
	catalog := Catalog{Securities: []Security{
		{SecID: 1, Active: true, SecCode: "SBERP", ShortName: "Сбербанк-п", Board: "TQBR"},
		{SecID: 2, Active: true, SecCode: "GAZP", ShortName: "Газпром", Board: "TQBR"},
	}}
	cfg := exportConfig{
		Boards:         []string{"TQBR"},
		AllTradesCodes: map[string]struct{}{},
		SecCodes:       []string{"SBER", "Газпром"},
	}
	plan := buildExportPlan(catalog, cfg)
	if len(plan.Quotations) != 2 {
		t.Fatalf("Contains и ShortName должны совпасть: %+v", plan.Quotations)
	}
}

func TestExportConfigFromEnv(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "SBER,positions,MXZ6")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "ALL")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "ALL")
	t.Setenv("EXPORT_PERIOD_SECONDS", "60,300")
	t.Setenv("EXPORT_CANDLE_COUNT", "100")

	cfg := exportConfigFromEnv()
	if len(cfg.Boards) != 2 || cfg.Boards[0] != "TQBR" {
		t.Fatalf("boards = %v", cfg.Boards)
	}
	if !cfg.AllTradesAll && len(cfg.AllTradesCodes) != 2 {
		t.Fatalf("alltrades = %+v", cfg)
	}
	if !cfg.Positions || !cfg.SecInfoAll || cfg.CandleCount != 100 {
		t.Fatalf("config = %+v", cfg)
	}
	if len(cfg.SecCodes) != 1 || cfg.SecCodes[0] != "ALL" {
		t.Fatalf("sec codes = %v", cfg.SecCodes)
	}
	if len(cfg.PeriodSeconds) != 2 {
		t.Fatalf("periods = %v", cfg.PeriodSeconds)
	}
}

func TestExportConfigCandleCountBounds(t *testing.T) {
	t.Setenv("EXPORT_CANDLE_COUNT", "-2")
	if got := exportConfigFromEnv().CandleCount; got != ExportCandleCount {
		t.Fatalf("count = %d, want default %d", got, ExportCandleCount)
	}
	t.Setenv("EXPORT_CANDLE_COUNT", "-1")
	if got := exportConfigFromEnv().CandleCount; got != -1 {
		t.Fatalf("count = %d, want -1", got)
	}
}

func TestLoadExportConfigUniverseFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "universe.txt")
	if err := os.WriteFile(path, []byte("# comment\nSBER\nGAZP\n# end\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,TQCB,TQOB,TQOY,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "OLD,positions,MXZ6")
	t.Setenv("EXPORT_UNIVERSE_FILE", path)

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	if len(cfg.AllTradesCodes) != 2 {
		t.Fatalf("codes = %v, want only file codes", cfg.AllTradesCodes)
	}
	for _, code := range []string{"SBER", "GAZP"} {
		if _, ok := cfg.AllTradesCodes[code]; !ok {
			t.Fatalf("missing %s in %v", code, cfg.AllTradesCodes)
		}
	}
	if _, ok := cfg.AllTradesCodes["OLD"]; ok {
		t.Fatal("file codes must replace literal EXPORT_ALL_TRADES codes")
	}
	if _, ok := cfg.AllTradesCodes["MXZ6"]; ok {
		t.Fatal("file codes must replace literal EXPORT_ALL_TRADES codes")
	}
	if !cfg.Positions || cfg.UniverseFile != path {
		t.Fatalf("config = %+v", cfg)
	}
}

func TestLoadExportConfigUniverseFileErrors(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "SBER")
	path := filepath.Join(t.TempDir(), "universe.txt")
	if err := os.WriteFile(path, []byte("# only comment\n\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_UNIVERSE_FILE", path)
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("want error for empty universe file")
	}

	t.Setenv("EXPORT_UNIVERSE_FILE", filepath.Join(t.TempDir(), "missing.txt"))
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("want error for missing universe file")
	}
}

func TestConfigLoaderKeepsLastGoodConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "universe.txt")
	if err := os.WriteFile(path, []byte("SBER\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", path)
	loader := newConfigLoader(loadExportConfig)

	first, err := loader.Load()
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := first.AllTradesCodes["SBER"]; !ok {
		t.Fatalf("first config = %+v", first.AllTradesCodes)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	second, err := loader.Load()
	if err != nil {
		t.Fatalf("reload failure must keep last-good config, got error: %v", err)
	}
	if _, ok := second.AllTradesCodes["SBER"]; !ok {
		t.Fatalf("reload failure lost previous config: %+v", second.AllTradesCodes)
	}
}

func orderbookTestCatalog() Catalog {
	return Catalog{
		Securities: []Security{
			{SecID: 10, Active: true, SecCode: "TQCB1", Board: "TQCB", SecType: "BOND"},
			{SecID: 11, Active: true, SecCode: "TQCB2", Board: "TQCB", SecType: "BOND"},
			{SecID: 12, Active: false, SecCode: "TQCBINACTIVE", Board: "TQCB", SecType: "BOND"},
			{SecID: 13, Active: true, SecCode: "TQOB1", Board: "TQOB", SecType: "BOND"},
			{SecID: 14, Active: true, SecCode: "TQOY1", Board: "TQOY", SecType: "BOND"},
			{SecID: 15, Active: true, SecCode: "SBER", Board: "TQBR", SecType: "SHARE"},
			{SecID: 16, Active: true, SecCode: "MXZ6", Board: "FUT", SecType: "FUT"},
			{SecID: 0, Active: true, SecCode: "NOSECID", Board: "TQCB", SecType: "BOND"},
			{SecID: 17, Active: true, SecCode: "", Board: "TQCB", SecType: "BOND"},
		},
		CandleKinds: []CandleKind{{ID: 1, Period: 60, Name: "1 мин"}},
	}
}

func quoteSymbols(plan exportPlan) []Symbol {
	return symbolsOf(plan.Quotes)
}

func TestExportPlanOrderbookAllThreeBoards(t *testing.T) {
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
	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	want := []Symbol{
		{Board: "TQCB", SecCode: "TQCB1"},
		{Board: "TQCB", SecCode: "TQCB2"},
		{Board: "TQOB", SecCode: "TQOB1"},
		{Board: "TQOY", SecCode: "TQOY1"},
	}
	got := quoteSymbols(plan)
	if len(got) != len(want) {
		t.Fatalf("quotes = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("quotes[%d] = %+v, want %+v (all: %+v)", i, got[i], want[i], got)
		}
	}
	if sub := plan.Subscription(); len(sub.Quotes) != len(want) {
		t.Fatalf("subscription quotes = %+v", sub.Quotes)
	}
}

func TestExportPlanOrderbookSelectedBoardSecCode(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR,TQCB,TQOB,TQOY,FUT")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "TQOY:TQOY1, TQOB:TQOB1, TQCB:UNKNOWN, TQCB:TQCB1, TQCB:TQCB1")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	got := quoteSymbols(plan)
	want := []Symbol{
		{Board: "TQCB", SecCode: "TQCB1"},
		{Board: "TQOB", SecCode: "TQOB1"},
		{Board: "TQOY", SecCode: "TQOY1"},
	}
	if len(got) != len(want) {
		t.Fatalf("quotes = %+v, want %+v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("quotes[%d] = %+v, want %+v", i, got[i], want[i])
		}
	}
	for _, symbol := range got {
		if symbol.Board == "" || symbol.SecCode == "" {
			t.Fatalf("empty identity in %+v", got)
		}
	}
}

func TestExportPlanQuotationsOnlyDoesNotEnableOrderbook(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "ALL")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	if len(plan.Quotations) == 0 {
		t.Fatal("quotations-only config must still plan quotations")
	}
	if len(plan.Quotes) != 0 {
		t.Fatalf("quotations-only config enabled L2: %+v", plan.Quotes)
	}
	if sub := plan.Subscription(); len(sub.Quotes) != 0 {
		t.Fatalf("subscription quotes = %+v, want none", sub.Quotes)
	}
}

func TestOrderbookConfigSourcesAndReload(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "orderbook.txt")
	if err := os.WriteFile(path, []byte("# comment\nTQCB:TQCB1\nTQOB:TQOB1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	if got := quoteSymbols(plan); len(got) != 2 || got[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) || got[1] != (Symbol{Board: "TQOB", SecCode: "TQOB1"}) {
		t.Fatalf("file quotes = %+v", got)
	}

	if err := os.WriteFile(path, []byte("TQOY:TQOY1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cfg, err = loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	plan = buildExportPlan(orderbookTestCatalog(), cfg)
	if got := quoteSymbols(plan); len(got) != 1 || got[0] != (Symbol{Board: "TQOY", SecCode: "TQOY1"}) {
		t.Fatalf("reloaded file quotes = %+v", got)
	}

	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
	reloaded, err := loadExportConfig()
	if err == nil {
		t.Fatal("conflict between EXPORT_ORDERBOOK_CODES and EXPORT_ORDERBOOK_UNIVERSE_FILE must be an error")
	}
	if !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_CODES") || !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_UNIVERSE_FILE") {
		t.Fatalf("conflict error = %v", err)
	}
	if plan := buildExportPlan(orderbookTestCatalog(), reloaded); len(plan.Quotes) != 0 {
		t.Fatalf("conflict must not enable partial L2: %+v", plan.Quotes)
	}

	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	if err := os.WriteFile(path, []byte("SBER\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("board-less file entry must be rejected")
	}
	if err := os.WriteFile(path, []byte("# empty\n\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("empty orderbook universe file must be rejected")
	}

	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", filepath.Join(dir, "missing.txt"))
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("missing orderbook universe file must be rejected")
	}

	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "TQCB:TQCB1,TQCB")
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("malformed board:sec_code must be rejected")
	}
	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL,TQCB:TQCB1")
	if _, err := loadExportConfig(); err == nil {
		t.Fatal("ALL combined with explicit symbols must be rejected")
	}
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	cfg, err = loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	if plan := buildExportPlan(orderbookTestCatalog(), cfg); len(plan.Quotes) != 0 {
		t.Fatalf("empty config must disable L2: %+v", plan.Quotes)
	}
}

func TestConfigLoaderKeepsLastGoodOrderbookConfig(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orderbook.txt")
	if err := os.WriteFile(path, []byte("TQCB:TQCB1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)
	loader := newConfigLoader(loadExportConfig)

	first, err := loader.Load()
	if err != nil {
		t.Fatal(err)
	}
	if got := quoteSymbols(buildExportPlan(orderbookTestCatalog(), first)); len(got) != 1 || got[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("first orderbook quotes = %+v", got)
	}
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	second, err := loader.Load()
	if err != nil {
		t.Fatalf("reload failure must keep last-good orderbook config, got error: %v", err)
	}
	if got := quoteSymbols(buildExportPlan(orderbookTestCatalog(), second)); len(got) != 1 || got[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("reload failure lost orderbook config: %+v", got)
	}
}

func TestConfigLoaderFirstOrderbookConflictReturnsError(t *testing.T) {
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

	loader := newConfigLoader(loadExportConfig)
	cfg, err := loader.Load()
	if err == nil {
		t.Fatalf("first Load with conflicting orderbook sources must fail, got cfg=%+v", cfg)
	}
	if !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_CODES") || !strings.Contains(err.Error(), "EXPORT_ORDERBOOK_UNIVERSE_FILE") {
		t.Fatalf("error = %v, want both source names", err)
	}
	if plan := buildExportPlan(orderbookTestCatalog(), cfg); len(plan.Quotes) != 0 {
		t.Fatalf("failed first Load returned L2 selection: %+v", plan.Quotes)
	}
}

func TestConfigLoaderFirstInvalidOrderbookFileReturnsError(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orderbook.txt")
	if err := os.WriteFile(path, []byte("SBER\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)

	loader := newConfigLoader(loadExportConfig)
	if cfg, err := loader.Load(); err == nil {
		t.Fatalf("first Load with invalid orderbook universe file must fail, got cfg=%+v", cfg)
	}
}

func TestConfigLoaderKeepsLastGoodOrderbookOnReloadConflict(t *testing.T) {
	path := filepath.Join(t.TempDir(), "orderbook.txt")
	if err := os.WriteFile(path, []byte("TQCB:TQCB1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", path)
	loader := newConfigLoader(loadExportConfig)

	if _, err := loader.Load(); err != nil {
		t.Fatal(err)
	}
	t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
	second, err := loader.Load()
	if err != nil {
		t.Fatalf("reload conflict must keep last-good config, got error: %v", err)
	}
	if got := quoteSymbols(buildExportPlan(orderbookTestCatalog(), second)); len(got) != 1 || got[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("reload conflict lost orderbook config: %+v", got)
	}
}

func TestConfigLoaderFirstTradeUniverseErrorIsReturned(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQBR")
	t.Setenv("EXPORT_ALL_TRADES", "SBER")
	t.Setenv("EXPORT_UNIVERSE_FILE", filepath.Join(t.TempDir(), "missing.txt"))
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

	loader := newConfigLoader(loadExportConfig)
	if cfg, err := loader.Load(); err == nil {
		t.Fatalf("first Load with missing trade universe file must fail, got cfg=%+v", cfg)
	}
}

func TestExportPlanOrderbookWarnsMissingExplicitSymbols(t *testing.T) {
	t.Setenv("EXPORT_SEC_BOARDS", "TQCB,TQOB,TQOY")
	t.Setenv("EXPORT_ALL_TRADES", "")
	t.Setenv("EXPORT_UNIVERSE_FILE", "")
	t.Setenv("EXPORT_SEC_CODES", "")
	t.Setenv("EXPORT_SEC_INFO_NAMES", "")
	t.Setenv("EXPORT_ORDERBOOK_CODES", "TQCB:TQCB1,TQCB:MISSING,TQOB:UNKNOWN")
	t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")

	cfg, err := loadExportConfig()
	if err != nil {
		t.Fatal(err)
	}
	hook := logtest.NewGlobal()
	defer hook.Reset()

	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	if got := quoteSymbols(plan); len(got) != 1 || got[0] != (Symbol{Board: "TQCB", SecCode: "TQCB1"}) {
		t.Fatalf("quotes = %+v, want only TQCB1", got)
	}
	var messages []string
	for _, entry := range hook.AllEntries() {
		messages = append(messages, entry.Message)
		if strings.Contains(entry.Message, "orderbook") {
			for _, want := range []string{"requested 3", "matched 1", "missing 2", "TQCB:MISSING", "TQOB:UNKNOWN"} {
				if !strings.Contains(entry.Message, want) {
					t.Fatalf("warning = %q, want %q; logs=%q", entry.Message, want, messages)
				}
			}
			return
		}
	}
	t.Fatalf("orderbook requested/matched/missing warning not logged; logs=%q", messages)
}

func TestExportPlanOrderbookMissingLogIsBounded(t *testing.T) {
	cfg := baseExportConfig()
	cfg.OrderbookSymbols = make([]Symbol, 0, 25)
	for i := 1; i <= 25; i++ {
		cfg.OrderbookSymbols = append(cfg.OrderbookSymbols, Symbol{Board: "TQCB", SecCode: fmt.Sprintf("MISS%02d", i)})
	}
	hook := logtest.NewGlobal()
	defer hook.Reset()

	plan := buildExportPlan(orderbookTestCatalog(), cfg)
	if len(plan.Quotes) != 0 {
		t.Fatalf("quotes = %+v, want none", plan.Quotes)
	}
	var messages []string
	for _, entry := range hook.AllEntries() {
		messages = append(messages, entry.Message)
		if strings.Contains(entry.Message, "orderbook") {
			for _, want := range []string{"requested 25", "matched 0", "missing 25", "(+15 more)"} {
				if !strings.Contains(entry.Message, want) {
					t.Fatalf("warning = %q, want %q; logs=%q", entry.Message, want, messages)
				}
			}
			if strings.Contains(entry.Message, "MISS25") {
				t.Fatalf("missing list is not bounded: %q", entry.Message)
			}
			return
		}
	}
	t.Fatalf("bounded orderbook warning not logged; logs=%q", messages)
}

func TestExportConfigOrderbookAllRequiresResearchBoards(t *testing.T) {
	cases := []struct {
		name       string
		boards     string
		wantErr    bool
		wantBoards []string
	}{
		{name: "research-order-a", boards: "TQCB,TQOB,TQOY", wantBoards: []string{"TQCB", "TQOB", "TQOY"}},
		{name: "research-order-b", boards: "TQOY,TQCB,TQOB", wantBoards: []string{"TQOY", "TQCB", "TQOB"}},
		{name: "research-duplicates", boards: "TQCB,TQOY,TQCB,TQOB", wantBoards: []string{"TQCB", "TQOY", "TQOB"}},
		{name: "effective-default", boards: "", wantErr: true},
		{name: "tqbr-only", boards: "TQBR", wantErr: true},
		{name: "fut-only", boards: "FUT", wantErr: true},
		{name: "mixed", boards: "TQBR,TQCB,TQOB,TQOY,FUT", wantErr: true},
		{name: "partial", boards: "TQCB,TQOB", wantErr: true},
		{name: "extra", boards: "TQCB,TQOB,TQOY,FUT", wantErr: true},
		{name: "empty-entry", boards: "TQCB,,TQOB,TQOY", wantErr: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("EXPORT_SEC_BOARDS", tc.boards)
			t.Setenv("EXPORT_ORDERBOOK_CODES", "ALL")
			t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")
			t.Setenv("EXPORT_ALL_TRADES", "")
			t.Setenv("EXPORT_UNIVERSE_FILE", "")
			t.Setenv("EXPORT_SEC_CODES", "")
			t.Setenv("EXPORT_SEC_INFO_NAMES", "")
			cfg, err := loadExportConfig()
			if tc.wantErr {
				if err == nil {
					t.Fatalf("orderbook ALL on boards %q must be rejected", tc.boards)
				}
				if !strings.Contains(err.Error(), "EXPORT_SEC_BOARDS") || !strings.Contains(err.Error(), "TQCB,TQOB,TQOY") {
					t.Fatalf("error = %v, want EXPORT_SEC_BOARDS/TQCB,TQOB,TQOY diagnostic", err)
				}
				if cfg.OrderbookAll || len(cfg.OrderbookSymbols) > 0 {
					t.Fatalf("failed config must not leave partial L2 selection: %+v", cfg)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if !cfg.OrderbookAll {
				t.Fatalf("research triple %q must enable orderbook ALL: %+v", tc.boards, cfg)
			}
			if got := strings.Join(cfg.Boards, ","); got != strings.Join(tc.wantBoards, ",") {
				t.Fatalf("normalized boards = %q, want %q", cfg.Boards, tc.wantBoards)
			}
			plan := buildExportPlan(orderbookTestCatalog(), cfg)
			if got := quoteSymbols(plan); len(got) != 4 {
				t.Fatalf("research ALL quotes = %+v, want 4 across TQCB/TQOB/TQOY", got)
			}
		})
	}

	t.Run("explicit-small-list-unaffected", func(t *testing.T) {
		t.Setenv("EXPORT_SEC_BOARDS", "TQBR,TQCB,TQOB,TQOY,FUT")
		t.Setenv("EXPORT_ORDERBOOK_CODES", "TQCB:TQCB1,TQOB:TQOB1")
		t.Setenv("EXPORT_ORDERBOOK_UNIVERSE_FILE", "")
		t.Setenv("EXPORT_ALL_TRADES", "")
		t.Setenv("EXPORT_UNIVERSE_FILE", "")
		t.Setenv("EXPORT_SEC_CODES", "")
		t.Setenv("EXPORT_SEC_INFO_NAMES", "")
		cfg, err := loadExportConfig()
		if err != nil {
			t.Fatalf("explicit small-list path must stay allowed on mixed boards: %v", err)
		}
		if cfg.OrderbookAll {
			t.Fatalf("explicit list must not set OrderbookAll: %+v", cfg)
		}
		if plan := buildExportPlan(orderbookTestCatalog(), cfg); len(quoteSymbols(plan)) != 2 {
			t.Fatalf("explicit small-list quotes = %+v", quoteSymbols(plan))
		}
	})
}
