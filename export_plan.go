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
	Boards          []string
	AllTradesAll    bool
	AllTradesCodes  map[string]struct{}
	Positions       bool
	SecCodes        []string
	SecInfoAll      bool
	SecInfoNames    []string
	PeriodSeconds   []string
	CandleCount     int
	UniverseFile    string
	DailyHistory    bool
	DailyHistoryCnt int
	LatencyTrace    bool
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

// configLoader caches the last successfully loaded export configuration. If a
// reload fails (for example, the universe file is temporarily missing or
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

func (l *configLoader) Load() exportConfig {
	cfg, err := l.load()
	if err != nil {
		if l.have {
			log.Warnf("reload export config: %v; keeping previous %d trade codes", err, len(l.last.AllTradesCodes))
			return l.last
		}
		log.Warnf("load export config: %v; using environment settings", err)
		return cfg
	}
	if cfg.UniverseFile != "" && (!l.have || l.last.UniverseFile != cfg.UniverseFile ||
		!sameCodeSet(l.last.AllTradesCodes, cfg.AllTradesCodes)) {
		log.Infof("TRANSAQ universe: %d trade codes from %s", len(cfg.AllTradesCodes), cfg.UniverseFile)
	}
	l.last = cfg
	l.have = true
	return cfg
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
	}
}

func (p exportPlan) secInfoSymbols() []Symbol {
	return symbolsOf(p.SecInfo)
}

// subscribedSecIDs is the catalog-log "subscribed" set.
func (p exportPlan) subscribedSecIDs() map[int]struct{} {
	ids := make(map[int]struct{}, len(p.AllTrades))
	for _, sec := range p.AllTrades {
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

// buildExportPlan reproduces the selection rules of the old updateSecurities:
// boards and codes, the ALL and positions modes, bond sec_info suffixes and the
// candle period filter. Securities for the ClickHouse snapshot are collected
// independently of the feed selection.
func buildExportPlan(catalog Catalog, cfg exportConfig) exportPlan {
	plan := exportPlan{CandleCount: cfg.CandleCount}
	seenTrades := make(map[int]struct{})
	seenSecInfo := make(map[secInfoKey]struct{})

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
