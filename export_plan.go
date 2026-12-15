package main

import (
	"fmt"
	"os"
	"slices"
	"strconv"
	"strings"

	log "github.com/sirupsen/logrus"
)

// exportConfig is the parsed EXPORT_* filter set. It is transport-neutral: the
// same plan is executed by the native and the legacy gRPC provider.
type exportConfig struct {
	Boards           []string
	AllTradesAll     bool
	AllTradesCodes   map[string]struct{}
	Positions        bool
	SecCodes         []string
	SecInfoAll       bool
	SecInfoNames     []string
	PeriodSeconds    []string
	CandleCount      int
	UniverseFile     string
	DailyHistory     bool
	DailyHistoryCnt  int
	LatencyTrace     bool
	OrderbookAll     bool
	OrderbookSymbols []Symbol
	OrderbookFile    string
	orderbookErr     error
}

// exportConfigFromEnv reads the filters exactly as the pre-provider code did.
func exportConfigFromEnv() exportConfig {
	universe := exportUniverseFromEnv()
	cfg := exportConfig{
		Boards:          universe.boards,
		AllTradesAll:    universe.all,
		AllTradesCodes:  universe.codes,
		Positions:       universe.positions,
		CandleCount:     ExportCandleCount,
		DailyHistory:    envBool("EXPORT_DAILY_HISTORY"),
		DailyHistoryCnt: defaultDailyHistoryCount,
		LatencyTrace:    envBool("EXPORT_LATENCY_TRACE"),
	}
	if codes := os.Getenv("EXPORT_SEC_CODES"); codes != "" {
		cfg.SecCodes = strings.Split(codes, ",")
	}
	if names := os.Getenv("EXPORT_SEC_INFO_NAMES"); names != "" {
		cfg.SecInfoNames = strings.Split(names, ",")
	}
	cfg.SecInfoAll = slices.Contains(cfg.SecInfoNames, "ALL")
	if periods := os.Getenv("EXPORT_PERIOD_SECONDS"); periods != "" {
		cfg.PeriodSeconds = strings.Split(periods, ",")
	}
	if count, err := strconv.Atoi(os.Getenv("EXPORT_CANDLE_COUNT")); err == nil && count > -2 {
		cfg.CandleCount = count
	}
	if raw := strings.TrimSpace(os.Getenv("EXPORT_DAILY_HISTORY_COUNT")); raw != "" {
		count, err := strconv.Atoi(raw)
		if err == nil && count >= 2 && count <= 65535 {
			cfg.DailyHistoryCnt = count
		} else {
			log.Warnf("EXPORT_DAILY_HISTORY_COUNT=%q is invalid (expected 2..65535), using default %d", raw, defaultDailyHistoryCount)
		}
	}
	codes := strings.TrimSpace(os.Getenv("EXPORT_ORDERBOOK_CODES"))
	path := strings.TrimSpace(os.Getenv("EXPORT_ORDERBOOK_UNIVERSE_FILE"))
	if codes != "" && path != "" {
		cfg.orderbookErr = fmt.Errorf("EXPORT_ORDERBOOK_CODES and EXPORT_ORDERBOOK_UNIVERSE_FILE are mutually exclusive")
	} else {
		cfg.OrderbookAll, cfg.OrderbookSymbols, cfg.orderbookErr = parseOrderbookCodes(codes)
	}
	return cfg
}

func historyConcurrencyFromEnv() (int, error) {
	value := strings.TrimSpace(os.Getenv("TRANSAQ_HISTORY_CONCURRENCY"))
	if value == "" {
		return 0, nil
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < -1 {
		return 0, fmt.Errorf("TRANSAQ_HISTORY_CONCURRENCY must be -1 or a non-negative integer, got %q", value)
	}
	return n, nil
}

func envBool(name string) bool {
	value, err := strconv.ParseBool(strings.TrimSpace(os.Getenv(name)))
	if err == nil {
		return value
	}
	switch strings.ToLower(strings.TrimSpace(os.Getenv(name))) {
	case "yes", "on", "1":
		return true
	default:
		return false
	}
}

// loadExportConfig reads the environment filters and, when EXPORT_UNIVERSE_FILE
// is set, replaces the literal trade-code list with the codes from that file.
// The file is re-read on every call, so a reconnect picks up an autonomous
// universe refresh without restarting the service.
func loadExportConfig() (exportConfig, error) {
	cfg := exportConfigFromEnv()
	if cfg.orderbookErr != nil {
		cfg.OrderbookAll = false
		cfg.OrderbookSymbols = nil
		return cfg, cfg.orderbookErr
	}
	if path := strings.TrimSpace(os.Getenv("EXPORT_ORDERBOOK_UNIVERSE_FILE")); path != "" {
		all, symbols, err := readOrderbookUniverseFile(path)
		if err != nil {
			cfg.OrderbookAll = false
			cfg.OrderbookSymbols = nil
			return cfg, err
		}
		cfg.OrderbookAll = all
		cfg.OrderbookSymbols = symbols
		cfg.OrderbookFile = path
	}
	if cfg.OrderbookAll {
		boards, err := validateOrderbookAllBoards(cfg.Boards)
		if err != nil {
			cfg.OrderbookAll = false
			cfg.OrderbookSymbols = nil
			return cfg, err
		}
		cfg.Boards = boards
	}
	path := strings.TrimSpace(os.Getenv("EXPORT_UNIVERSE_FILE"))
	if path == "" {
		return cfg, nil
	}
	if cfg.AllTradesAll {
		log.Warnf("EXPORT_ALL_TRADES=ALL takes precedence over EXPORT_UNIVERSE_FILE=%s", path)
	}
	codes, err := readTradeUniverseFile(path)
	if err != nil {
		return cfg, err
	}
	cfg.AllTradesCodes = codes
	cfg.UniverseFile = path
	return cfg, nil
}

// parseOrderbookCodes parses EXPORT_ORDERBOOK_CODES: empty disables L2, ALL
// selects every active security on EXPORT_SEC_BOARDS, otherwise a list of
// BOARD:SECCODE pairs.
func parseOrderbookCodes(raw string) (bool, []Symbol, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false, nil, nil
	}
	tokens := strings.Split(raw, ",")
	symbols := make([]Symbol, 0, len(tokens))
	seen := make(map[Symbol]struct{}, len(tokens))
	all := false
	for _, rawToken := range tokens {
		token := strings.TrimSpace(rawToken)
		if token == "" {
			return false, nil, fmt.Errorf("EXPORT_ORDERBOOK_CODES: empty entry")
		}
		if strings.EqualFold(token, "ALL") {
			if len(tokens) != 1 {
				return false, nil, fmt.Errorf("EXPORT_ORDERBOOK_CODES: ALL must be used alone")
			}
			all = true
			continue
		}
		symbol, err := parseOrderbookSymbol(token)
		if err != nil {
			return false, nil, fmt.Errorf("EXPORT_ORDERBOOK_CODES: %w", err)
		}
		if _, ok := seen[symbol]; !ok {
			seen[symbol] = struct{}{}
			symbols = append(symbols, symbol)
		}
	}
	return all, symbols, nil
}

func parseOrderbookSymbol(token string) (Symbol, error) {
	board, secCode, found := strings.Cut(token, ":")
	board = strings.TrimSpace(board)
	secCode = strings.TrimSpace(secCode)
	if !found || board == "" || secCode == "" || strings.Contains(secCode, ":") {
		return Symbol{}, fmt.Errorf("invalid orderbook symbol %q: want BOARD:SECCODE", token)
	}
	return Symbol{Board: board, SecCode: secCode}, nil
}

// readOrderbookUniverseFile reads a board-aware orderbook universe file. Each
// non-comment entry is BOARD:SECCODE; ALL alone selects all active securities
// on EXPORT_SEC_BOARDS like EXPORT_ORDERBOOK_CODES=ALL.
func readOrderbookUniverseFile(path string) (bool, []Symbol, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return false, nil, fmt.Errorf("read orderbook universe file %s: %w", path, err)
	}
	var symbols []Symbol
	seen := make(map[Symbol]struct{})
	all := false
	for lineNo, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		for _, rawToken := range strings.Split(line, ",") {
			token := strings.TrimSpace(rawToken)
			if token == "" || strings.HasPrefix(token, "#") {
				continue
			}
			if strings.EqualFold(token, "ALL") {
				all = true
				continue
			}
			symbol, err := parseOrderbookSymbol(token)
			if err != nil {
				return false, nil, fmt.Errorf("%s:%d: %w", path, lineNo+1, err)
			}
			if _, ok := seen[symbol]; ok {
				continue
			}
			seen[symbol] = struct{}{}
			symbols = append(symbols, symbol)
		}
	}
	if all && len(symbols) > 0 {
		return false, nil, fmt.Errorf("orderbook universe file %s mixes ALL with explicit symbols", path)
	}
	if all {
		return true, nil, nil
	}
	if len(symbols) == 0 {
		return false, nil, fmt.Errorf("orderbook universe file %s has no symbols", path)
	}
	return false, symbols, nil
}

// validateOrderbookAllBoards gates the full L2 pool: orderbook ALL is allowed
// only on the exact bond research board set TQCB/TQOB/TQOY. Board order does
// not matter; duplicates are de-duplicated and empty entries are rejected like
// parseOrderbookCodes. Explicit small-list orderbook configs are not gated.
func validateOrderbookAllBoards(boards []string) ([]string, error) {
	seen := make(map[string]bool, len(boards))
	normalized := make([]string, 0, len(boards))
	for _, raw := range boards {
		board := strings.TrimSpace(raw)
		if board == "" {
			return nil, fmt.Errorf("EXPORT_SEC_BOARDS: empty entry (orderbook ALL requires exactly TQCB,TQOB,TQOY)")
		}
		if seen[board] {
			continue
		}
		seen[board] = true
		normalized = append(normalized, board)
	}
	if len(seen) != 3 || !seen["TQCB"] || !seen["TQOB"] || !seen["TQOY"] {
		return nil, fmt.Errorf("orderbook ALL (EXPORT_ORDERBOOK_CODES=ALL/EXPORT_ORDERBOOK_UNIVERSE_FILE=ALL) requires EXPORT_SEC_BOARDS exactly TQCB,TQOB,TQOY; got %q", strings.Join(boards, ","))
	}
	return normalized, nil
}

func readTradeUniverseFile(path string) (map[string]struct{}, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read universe file %s: %w", path, err)
	}
	codes := make(map[string]struct{})
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		for _, part := range strings.Split(line, ",") {
			code := strings.TrimSpace(part)
			if code != "" && !strings.HasPrefix(code, "#") {
				codes[code] = struct{}{}
			}
		}
	}
	if len(codes) == 0 {
		return nil, fmt.Errorf("universe file %s has no codes", path)
	}
	return codes, nil
}

// configLoader caches the last successfully loaded export configuration. The
// first Load error is returned to the caller so startup cannot silently run
// with a disabled or partial feed selection. If a reload fails after a
// successful load (for example, the universe file is temporarily missing or
// corrupt), the previous configuration is kept so a reconnect never loses the
// subscription.
type configLoader struct {
	load func() (exportConfig, error)
	last exportConfig
	have bool
}

func newConfigLoader(load func() (exportConfig, error)) *configLoader {
	return &configLoader{load: load}
}

func (l *configLoader) Load() (exportConfig, error) {
	cfg, err := l.load()
	if err != nil {
		if l.have {
			log.Warnf("reload export config: %v; keeping previous %d trade codes, %d orderbook symbols",
				err, len(l.last.AllTradesCodes), len(l.last.OrderbookSymbols))
			return l.last, nil
		}
		return exportConfig{}, err
	}
	if cfg.UniverseFile != "" && (!l.have || l.last.UniverseFile != cfg.UniverseFile ||
		!sameCodeSet(l.last.AllTradesCodes, cfg.AllTradesCodes)) {
		log.Infof("TRANSAQ universe: %d trade codes from %s", len(cfg.AllTradesCodes), cfg.UniverseFile)
	}
	if cfg.OrderbookFile != "" && (!l.have || l.last.OrderbookFile != cfg.OrderbookFile ||
		l.last.OrderbookAll != cfg.OrderbookAll || !sameSymbols(l.last.OrderbookSymbols, cfg.OrderbookSymbols)) {
		if cfg.OrderbookAll {
			log.Infof("TRANSAQ orderbook universe: ALL active on %s from %s", strings.Join(cfg.Boards, ","), cfg.OrderbookFile)
		} else {
			log.Infof("TRANSAQ orderbook universe: %d symbols from %s", len(cfg.OrderbookSymbols), cfg.OrderbookFile)
		}
	}
	l.last = cfg
	l.have = true
	return cfg, nil
}

func sameCodeSet(left, right map[string]struct{}) bool {
	if len(left) != len(right) {
		return false
	}
	for code := range left {
		if _, ok := right[code]; !ok {
			return false
		}
	}
	return true
}

func sameSymbols(left, right []Symbol) bool {
	if len(left) != len(right) {
		return false
	}
	for i := range left {
		if left[i] != right[i] {
			return false
		}
	}
	return true
}

// historyRequest is one gethistorydata query selected by the plan.
type historyRequest struct {
	Security Security
	Kind     CandleKind
}

// exportPlan is the result of applying EXPORT_* to the session catalog.
type exportPlan struct {
	Securities  []Security
	AllTrades   []Security
	Quotations  []Security
	Quotes      []Security
	SecInfo     []Security
	History     []historyRequest
	CandleCount int
	// DailyHistory lists every active security on EXPORT_SEC_BOARDS when
	// EXPORT_DAILY_HISTORY is on: the daily price must exist for all of them
	// (all bonds for yield calculation), not only for the trade universe.
	DailyHistory []Security
}

// Subscription renders the plan as the provider feed selection.
func (p exportPlan) Subscription() Subscription {
	return Subscription{
		AllTrades:  symbolsOf(p.AllTrades),
		Quotations: symbolsOf(p.Quotations),
		Quotes:     symbolsOf(p.Quotes),
	}
}

func (p exportPlan) secInfoSymbols() []Symbol {
	return symbolsOf(p.SecInfo)
}

// subscribedSecIDs is the catalog-log "subscribed" set.
func (p exportPlan) subscribedSecIDs() map[int]struct{} {
	ids := make(map[int]struct{}, len(p.AllTrades)+len(p.Quotes))
	for _, sec := range p.AllTrades {
		ids[sec.SecID] = struct{}{}
	}
	for _, sec := range p.Quotes {
		ids[sec.SecID] = struct{}{}
	}
	return ids
}

func symbolsOf(items []Security) []Symbol {
	symbols := make([]Symbol, 0, len(items))
	for _, sec := range items {
		symbols = append(symbols, sec.Symbol())
	}
	return symbols
}

type secInfoKey struct {
	SecID   int
	Market  int
	SecCode string
}

const orderbookMissingLogLimit = 10

func orderbookEnabled(cfg exportConfig) bool {
	return cfg.OrderbookAll || len(cfg.OrderbookSymbols) > 0
}

// validateOrderbookPlan rejects an enabled orderbook that matched no catalog
// securities: a partial night catalog must not silently run without L2.
func validateOrderbookPlan(cfg exportConfig, plan exportPlan, catalogSize int) error {
	if !orderbookEnabled(cfg) || len(plan.Quotes) > 0 {
		return nil
	}
	if cfg.OrderbookAll {
		return fmt.Errorf("TRANSAQ catalog is not ready: orderbook is enabled (ALL on boards %s) but quotes subscription is empty among %d catalog securities", strings.Join(cfg.Boards, ","), catalogSize)
	}
	return fmt.Errorf("TRANSAQ catalog is not ready: orderbook is enabled (%d requested symbols) but quotes subscription is empty among %d catalog securities", len(cfg.OrderbookSymbols), catalogSize)
}

func warnMissingOrderbookSymbols(cfg exportConfig, plan exportPlan) {
	if cfg.OrderbookAll || len(cfg.OrderbookSymbols) == 0 {
		return
	}
	matched := make(map[Symbol]struct{}, len(plan.Quotes))
	for _, sec := range plan.Quotes {
		matched[sec.Symbol()] = struct{}{}
	}
	seen := make(map[Symbol]struct{}, len(cfg.OrderbookSymbols))
	missing := make([]Symbol, 0)
	requested := 0
	for _, symbol := range cfg.OrderbookSymbols {
		if _, ok := seen[symbol]; ok {
			continue
		}
		seen[symbol] = struct{}{}
		requested++
		if _, ok := matched[symbol]; !ok {
			missing = append(missing, symbol)
		}
	}
	if len(missing) == 0 {
		return
	}
	listed := missing
	suffix := ""
	if len(listed) > orderbookMissingLogLimit {
		listed = listed[:orderbookMissingLogLimit]
		suffix = fmt.Sprintf(" (+%d more)", len(missing)-orderbookMissingLogLimit)
	}
	names := make([]string, 0, len(listed))
	for _, symbol := range listed {
		names = append(names, symbol.String())
	}
	log.Warnf("TRANSAQ orderbook: requested %d, matched %d, missing %d: %s%s",
		requested, requested-len(missing), len(missing), strings.Join(names, ", "), suffix)
}

// buildExportPlan reproduces the selection rules of the old updateSecurities:
// boards and codes, the ALL and positions modes, bond sec_info suffixes and the
// candle period filter. Securities for the ClickHouse snapshot are collected
// independently of the feed selection.
func buildExportPlan(catalog Catalog, cfg exportConfig) exportPlan {
	plan := buildExportPlanQuiet(catalog, cfg)
	warnMissingOrderbookSymbols(cfg, plan)
	return plan
}

// buildExportPlanQuiet is buildExportPlan without the full-catalog missing
// symbol warning; late catalog sections use it to avoid warning about symbols
// that are already subscribed from the initial catalog.
func buildExportPlanQuiet(catalog Catalog, cfg exportConfig) exportPlan {
	plan := exportPlan{CandleCount: cfg.CandleCount}
	seenTrades := make(map[int]struct{})
	seenSecInfo := make(map[secInfoKey]struct{})
	orderbookSymbols := make(map[Symbol]struct{}, len(cfg.OrderbookSymbols))
	for _, symbol := range cfg.OrderbookSymbols {
		if symbol.Board != "" && symbol.SecCode != "" {
			orderbookSymbols[symbol] = struct{}{}
		}
	}
	seenQuotes := make(map[Symbol]struct{})

	for _, sec := range catalog.Securities {
		inBoard := slices.Contains(cfg.Boards, sec.Board)
		if inBoard && (cfg.AllTradesAll || hasCode(cfg.AllTradesCodes, sec.SecCode)) {
			if _, seen := seenTrades[sec.SecID]; !seen {
				seenTrades[sec.SecID] = struct{}{}
				plan.AllTrades = append(plan.AllTrades, sec)
			}
		}
		if sec.SecType == "BOND" {
			key := secInfoKey{SecID: sec.SecID, Market: sec.Market, SecCode: sec.SecCode}
			if _, seen := seenSecInfo[key]; !seen && wantSecInfo(sec, cfg) {
				seenSecInfo[key] = struct{}{}
				plan.SecInfo = append(plan.SecInfo, sec)
			}
		}
		if sec.SecID == 0 || !sec.Active || len(sec.SecCode) > 16 {
			continue
		}
		plan.Securities = append(plan.Securities, sec)
		if cfg.DailyHistory && inBoard {
			plan.DailyHistory = append(plan.DailyHistory, sec)
		}
		if sec.Board != "" && sec.SecCode != "" && (cfg.OrderbookAll || len(orderbookSymbols) > 0) {
			symbol := sec.Symbol()
			_, explicit := orderbookSymbols[symbol]
			if (cfg.OrderbookAll && inBoard) || explicit {
				if _, seen := seenQuotes[symbol]; !seen {
					seenQuotes[symbol] = struct{}{}
					plan.Quotes = append(plan.Quotes, sec)
				}
			}
		}
		if !inBoard || len(cfg.SecCodes) == 0 {
			continue
		}
		if !matchExportCode(sec, cfg.SecCodes) {
			continue
		}
		plan.Quotations = append(plan.Quotations, sec)
		if cfg.CandleCount == 0 {
			continue
		}
		for _, kind := range catalog.CandleKinds {
			if !periodSelected(kind, cfg.PeriodSeconds) {
				continue
			}
			plan.History = append(plan.History, historyRequest{Security: sec, Kind: kind})
		}
	}
	return plan
}

func hasCode(codes map[string]struct{}, code string) bool {
	_, ok := codes[code]
	return ok
}

func wantSecInfo(sec Security, cfg exportConfig) bool {
	if cfg.SecInfoAll {
		return true
	}
	for _, name := range cfg.SecInfoNames {
		if strings.HasSuffix(sec.ShortName, name) {
			return true
		}
	}
	return false
}

// matchExportCode keeps the historical matching, including Contains and the
// short-name match.
func matchExportCode(sec Security, codes []string) bool {
	for _, code := range codes {
		if code == sec.SecCode || strings.Contains(sec.SecCode, code) ||
			code == sec.ShortName || code == "ALL" {
			return true
		}
	}
	return false
}

func periodSelected(kind CandleKind, periods []string) bool {
	if len(periods) == 0 {
		return true
	}
	seconds := strconv.Itoa(kind.Period)
	return slices.Contains(periods, seconds)
}
