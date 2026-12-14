// Command universe builds the export universe for the staging subscription:
// the most liquid MOEX instruments by today's turnover across shares, index
// and other futures, money market funds and bonds (OFZ and corporate/FX).
//
// The list is checked into deploy/staging/universe-imoex-ofz.txt and is also
// refreshed autonomously on palmshell by the transaq-universe systemd timer.
// A stale list does not fail the exporter: it silently stops subscribing to
// instruments that left the list, so refresh it before the quarterly index
// rebalancing, after futures expiries, on new bond issues and periodically for
// the liquidity cutoffs.
package main

import (
	"crypto/tls"
	"crypto/x509"
	"embed"
	"encoding/json"
	"flag"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

const (
	imoexURL = "https://iss.moex.com/iss/statistics/engines/stock/markets/index/analytics/IMOEX.json?iss.meta=off&limit=100"
	tqbrURL  = "https://iss.moex.com/iss/engines/stock/markets/shares/boards/TQBR/securities.json?iss.meta=off&iss.only=securities,marketdata"
	bondsURL = "https://iss.moex.com/iss/engines/stock/markets/bonds/boards/%s/securities.json?iss.meta=off&iss.only=securities,marketdata"
	fortsURL = "https://iss.moex.com/iss/engines/futures/markets/forts/securities.json?iss.meta=off&iss.only=securities,marketdata"

	topStocks            = 50
	topOtherFutureAssets = 20
	futuresPerAsset      = 2
	topMoneyMarketFunds  = 10
	topCorporateBonds    = 100
	topFxBonds           = 20
)

// Two quarterly contracts per index asset cover the roll: liquidity moves to
// the next contract a week or two before expiry, and it is already subscribed.
var (
	indexFutureAssets = []string{"MIX", "RTS", "MXI"}
	// IMOEXF is perpetual: its code never rolls.
	fixedFutures = []string{"IMOEXF"}
)

// quarterlyMonths are the FORTS month codes of March, June, September, December.
const quarterlyMonths = "HMUZ"

// certs is the public bundle of Russian Trusted CA roots used by MOEX ISS on
// hosts whose system trust store does not include the Ministry of Digital
// Development chain (palmshell). It is embedded so the universe timer works
// without depending on another repository checkout on the host.
//
//go:embed certs/*.crt
var certFS embed.FS

// block is one ISS response block: column names plus rows aligned to them.
type block struct {
	Columns []string `json:"columns"`
	Data    [][]any  `json:"data"`
}

// boardPayload is the pair of ISS blocks returned for a board query.
type boardPayload struct {
	Securities block `json:"securities"`
	Marketdata block `json:"marketdata"`
}

// issRow is one instrument joined with its marketdata turnover.
type issRow struct {
	SecID         string
	Board         string
	Status        string
	SecType       string
	ShortName     string
	SecName       string
	ListLevel     string
	FaceUnit      string
	MatDate       string
	AssetCode     string
	LastTradeDate string
	Turnover      float64
	NumTrades     float64
}

type httpClient struct {
	client     *http.Client
	retryDelay time.Duration
}

func moexRootCAs() (*x509.CertPool, error) {
	roots, err := x509.SystemCertPool()
	if err != nil || roots == nil {
		roots = x509.NewCertPool()
	}
	entries, err := certFS.ReadDir("certs")
	if err != nil {
		return nil, fmt.Errorf("read embedded MOEX certs: %w", err)
	}
	loaded := 0
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".crt") {
			continue
		}
		pem, err := certFS.ReadFile("certs/" + entry.Name())
		if err != nil {
			return nil, fmt.Errorf("read embedded cert %s: %w", entry.Name(), err)
		}
		if ok := roots.AppendCertsFromPEM(pem); !ok {
			return nil, fmt.Errorf("parse embedded cert %s: no certificates", entry.Name())
		}
		loaded++
	}
	if loaded == 0 {
		return nil, fmt.Errorf("no embedded MOEX certificates")
	}
	if extra := os.Getenv("MOEX_CA_BUNDLE"); extra != "" {
		for _, path := range strings.Split(extra, ",") {
			path = strings.TrimSpace(path)
			if path == "" {
				continue
			}
			pem, err := os.ReadFile(path)
			if err != nil {
				return nil, fmt.Errorf("read MOEX_CA_BUNDLE %q: %w", path, err)
			}
			if ok := roots.AppendCertsFromPEM(pem); !ok {
				return nil, fmt.Errorf("parse MOEX_CA_BUNDLE %q: no certificates", path)
			}
		}
	}
	return roots, nil
}

func newHTTPClient() (*httpClient, error) {
	roots, err := moexRootCAs()
	if err != nil {
		return nil, err
	}
	transport := &http.Transport{TLSClientConfig: &tls.Config{RootCAs: roots}}
	return &httpClient{client: &http.Client{Timeout: 20 * time.Second, Transport: transport}, retryDelay: 2 * time.Second}, nil
}

const httpAttempts = 3

func (c *httpClient) getJSON(url string, target any) error {
	var lastErr error
	for attempt := 1; attempt <= httpAttempts; attempt++ {
		retry, err := c.getJSONOnce(url, target)
		if err == nil {
			return nil
		}
		lastErr = err
		if !retry || attempt == httpAttempts {
			break
		}
		delay := c.retryDelay
		if delay <= 0 {
			delay = time.Second
		}
		time.Sleep(delay * time.Duration(attempt))
	}
	return lastErr
}

func (c *httpClient) getJSONOnce(url string, target any) (bool, error) {
	request, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return false, err
	}
	request.Header.Set("User-Agent", "transaq-clickhouse-exporter-universe/1.0")
	response, err := c.client.Do(request)
	if err != nil {
		return true, err
	}
	defer func() { _ = response.Body.Close() }()
	if response.StatusCode != http.StatusOK {
		retry := response.StatusCode == http.StatusTooManyRequests || response.StatusCode >= 500
		return retry, fmt.Errorf("%s: HTTP %d", url, response.StatusCode)
	}
	if err = json.NewDecoder(response.Body).Decode(target); err != nil {
		return false, fmt.Errorf("%s: decode: %w", url, err)
	}
	return false, nil
}

func (c *httpClient) getBoard(url string) (boardPayload, error) {
	var payload boardPayload
	if err := c.getJSON(url, &payload); err != nil {
		return boardPayload{}, err
	}
	return payload, nil
}

// columnValues returns every non-empty value of one column, looked up by name:
// ISS column order is not part of the contract.
func columnValues(b block, column string) ([]string, error) {
	index, err := columnIndex(b, column)
	if err != nil {
		return nil, err
	}
	values := make([]string, 0, len(b.Data))
	for _, row := range b.Data {
		if index >= len(row) {
			continue
		}
		value, ok := row[index].(string)
		if !ok || value == "" {
			continue
		}
		values = append(values, strings.TrimSpace(value))
	}
	return values, nil
}

func columnIndex(b block, column string) (int, error) {
	for i, name := range b.Columns {
		if name == column {
			return i, nil
		}
	}
	return 0, fmt.Errorf("column %q not found in %v", column, b.Columns)
}

func optionalColumnIndex(b block, column string) int {
	for i, name := range b.Columns {
		if name == column {
			return i
		}
	}
	return -1
}

func cellString(row []any, index int) string {
	if index < 0 || index >= len(row) {
		return ""
	}
	value, ok := row[index].(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(value)
}

func cellFloat(row []any, index int) float64 {
	if index < 0 || index >= len(row) {
		return 0
	}
	switch value := row[index].(type) {
	case float64:
		return value
	case int:
		return float64(value)
	case int64:
		return float64(value)
	case json.Number:
		parsed, _ := value.Float64()
		return parsed
	case string:
		parsed, _ := strconv.ParseFloat(strings.TrimSpace(value), 64)
		return parsed
	default:
		return 0
	}
}

func imoexCodes(c *httpClient) ([]string, error) {
	var payload struct {
		Analytics block `json:"analytics"`
	}
	if err := c.getJSON(imoexURL, &payload); err != nil {
		return nil, err
	}
	return columnValues(payload.Analytics, "ticker")
}

// joinBoardRows joins the securities and marketdata blocks by SECID. ISS
// endpoints are per board, so the board name is attached by the caller.
func joinBoardRows(payload boardPayload, board string) ([]issRow, error) {
	if len(payload.Securities.Columns) == 0 {
		return nil, fmt.Errorf("%s: securities block is empty", board)
	}
	secIDCol, err := columnIndex(payload.Securities, "SECID")
	if err != nil {
		return nil, fmt.Errorf("%s: %w", board, err)
	}
	statusCol := optionalColumnIndex(payload.Securities, "STATUS")
	secTypeCol := optionalColumnIndex(payload.Securities, "SECTYPE")
	shortNameCol := optionalColumnIndex(payload.Securities, "SHORTNAME")
	secNameCol := optionalColumnIndex(payload.Securities, "SECNAME")
	listLevelCol := optionalColumnIndex(payload.Securities, "LISTLEVEL")
	faceUnitCol := optionalColumnIndex(payload.Securities, "FACEUNIT")
	matDateCol := optionalColumnIndex(payload.Securities, "MATDATE")
	assetCodeCol := optionalColumnIndex(payload.Securities, "ASSETCODE")
	lastTradeCol := optionalColumnIndex(payload.Securities, "LASTTRADEDATE")

	mdSecIDCol := optionalColumnIndex(payload.Marketdata, "SECID")
	valRurCol := optionalColumnIndex(payload.Marketdata, "VALTODAY_RUR")
	valCol := optionalColumnIndex(payload.Marketdata, "VALTODAY")
	numTradesCol := optionalColumnIndex(payload.Marketdata, "NUMTRADES")
	market := make(map[string]struct {
		turnover  float64
		numTrades float64
	}, len(payload.Marketdata.Data))
	if mdSecIDCol >= 0 {
		for _, row := range payload.Marketdata.Data {
			secID := cellString(row, mdSecIDCol)
			if secID == "" {
				continue
			}
			turnover := 0.0
			if valRurCol >= 0 {
				turnover = cellFloat(row, valRurCol)
			}
			if turnover == 0 && valCol >= 0 {
				turnover = cellFloat(row, valCol)
			}
			market[secID] = struct {
				turnover  float64
				numTrades float64
			}{turnover: turnover, numTrades: cellFloat(row, numTradesCol)}
		}
	}

	rows := make([]issRow, 0, len(payload.Securities.Data))
	for _, row := range payload.Securities.Data {
		secID := cellString(row, secIDCol)
		if secID == "" {
			continue
		}
		md := market[secID]
		rows = append(rows, issRow{
			SecID:         secID,
			Board:         board,
			Status:        cellString(row, statusCol),
			SecType:       cellString(row, secTypeCol),
			ShortName:     cellString(row, shortNameCol),
			SecName:       cellString(row, secNameCol),
			ListLevel:     cellString(row, listLevelCol),
			FaceUnit:      cellString(row, faceUnitCol),
			MatDate:       cellString(row, matDateCol),
			AssetCode:     cellString(row, assetCodeCol),
			LastTradeDate: cellString(row, lastTradeCol),
			Turnover:      md.turnover,
			NumTrades:     md.numTrades,
		})
	}
	return rows, nil
}

func sortByTurnoverDesc(rows []issRow) {
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Turnover != rows[j].Turnover {
			return rows[i].Turnover > rows[j].Turnover
		}
		if rows[i].NumTrades != rows[j].NumTrades {
			return rows[i].NumTrades > rows[j].NumTrades
		}
		return rows[i].SecID < rows[j].SecID
	})
}

// keepLimit gives the hysteresis window: an instrument already present in the
// previous universe stays while it is within 1.5× the top-N cutoff, so a small
// daily turnover fluctuation does not silently drop it from the trade feed.
func keepLimit(top int) int {
	if top <= 0 {
		return 0
	}
	return top + top/2
}

func takeWithHysteresis(candidates []issRow, top int, keep map[string]struct{}) []string {
	limit := keepLimit(top)
	if limit == 0 || limit > len(candidates) {
		limit = len(candidates)
	}
	codes := make([]string, 0, limit)
	for i := 0; i < limit; i++ {
		row := candidates[i]
		if i < top {
			codes = append(codes, row.SecID)
			continue
		}
		if _, ok := keep[row.SecID]; ok {
			codes = append(codes, row.SecID)
		}
	}
	return codes
}

// selectLiquidShares returns the top-N shares on TQBR by turnover plus
// previously selected shares inside the hysteresis window. SECTION types 1/2
// are ordinary and preferred shares; ETF/ПИФ/ГДР rows are excluded.
func selectLiquidShares(rows []issRow, top int, keep map[string]struct{}) []string {
	candidates := make([]issRow, 0, len(rows))
	for _, row := range rows {
		if row.Status != "A" || (row.SecType != "1" && row.SecType != "2") || row.Turnover <= 0 {
			continue
		}
		candidates = append(candidates, row)
	}
	sortByTurnoverDesc(candidates)
	return takeWithHysteresis(candidates, top, keep)
}

// selectMoneyMarketFunds returns the top-N ruble money-market funds on TQBR.
// ISS has no dedicated "money market" flag, so the fund class is defined by
// the name and currency/gold funds are excluded.
func selectMoneyMarketFunds(rows []issRow, top int, keep map[string]struct{}) []string {
	candidates := make([]issRow, 0, len(rows))
	for _, row := range rows {
		if row.Status != "A" || row.SecType != "J" || row.Turnover <= 0 {
			continue
		}
		name := strings.ToLower(row.ShortName + " " + row.SecName)
		if !isMoneyMarketFundName(name) {
			continue
		}
		candidates = append(candidates, row)
	}
	sortByTurnoverDesc(candidates)
	return takeWithHysteresis(candidates, top, keep)
}

func isMoneyMarketFundName(name string) bool {
	for _, excluded := range []string{"юан", "золот", "валют", "доллар", "евро", "долгосроч", "облиг", "акци"} {
		if strings.Contains(name, excluded) {
			return false
		}
	}
	patterns := []string{
		"денежный рынок",
		"денежного рынка",
		"ликвидность",
		"ликвидный",
		"сберегательный",
		"сберегат",
		"ежедневный процент",
		"накопительный в рублях",
	}
	for _, pattern := range patterns {
		if strings.Contains(name, pattern) {
			return true
		}
	}
	return false
}

// activeBondCodes returns all active issues on a bond board, including issues
// with zero turnover today (new OFZ placements and illiquid bonds).
func activeBondCodes(rows []issRow) []string {
	seen := make(map[string]struct{})
	for _, row := range rows {
		if row.Status != "A" {
			continue
		}
		seen[row.SecID] = struct{}{}
	}
	codes := make([]string, 0, len(seen))
	for code := range seen {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes
}

// selectLiquidBonds returns the top-N active bonds by turnover plus previous
// bonds inside the hysteresis window.
func selectLiquidBonds(rows []issRow, top int, keep map[string]struct{}) []string {
	candidates := make([]issRow, 0, len(rows))
	for _, row := range rows {
		if row.Status != "A" || row.Turnover <= 0 {
			continue
		}
		candidates = append(candidates, row)
	}
	sortByTurnoverDesc(candidates)
	return takeWithHysteresis(candidates, top, keep)
}

func parseTradeDate(value string) (time.Time, bool) {
	if value == "" {
		return time.Time{}, false
	}
	parsed, err := time.Parse(time.DateOnly, value)
	if err != nil {
		return time.Time{}, false
	}
	return parsed, true
}

func dayStart(t time.Time) time.Time {
	return time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)
}

func looksLikeSpread(secID, assetCode string) bool {
	upSec := strings.ToUpper(secID)
	upAsset := strings.ToUpper(assetCode)
	if upAsset == "" {
		return false
	}
	return strings.HasPrefix(upSec, upAsset) && strings.Count(upSec, upAsset) > 1
}

// selectOtherFutures picks the top non-index FORTS assets by the turnover of
// their most liquid live contract and keeps up to perAsset nearest live
// contracts for each selected asset (covers the roll). Expired contracts and
// date spreads are skipped.
func selectOtherFutures(rows []issRow, indexAssets []string, today time.Time, topAssets, perAsset int, keep map[string]struct{}) ([]string, error) {
	indexSet := make(map[string]struct{}, len(indexAssets))
	for _, asset := range indexAssets {
		indexSet[strings.ToUpper(asset)] = struct{}{}
	}
	day := dayStart(today)
	liveByAsset := make(map[string][]issRow)
	for _, row := range rows {
		if row.AssetCode == "" || row.SecID == "" {
			continue
		}
		if _, isIndex := indexSet[strings.ToUpper(row.AssetCode)]; isIndex {
			continue
		}
		if looksLikeSpread(row.SecID, row.AssetCode) {
			continue
		}
		expiry, ok := parseTradeDate(row.LastTradeDate)
		if !ok || expiry.Before(day) {
			continue
		}
		liveByAsset[row.AssetCode] = append(liveByAsset[row.AssetCode], row)
	}
	type assetRank struct {
		code     string
		turnover float64
	}
	ranks := make([]assetRank, 0, len(liveByAsset))
	for asset, contracts := range liveByAsset {
		best := 0.0
		for _, contract := range contracts {
			if contract.Turnover > best {
				best = contract.Turnover
			}
		}
		ranks = append(ranks, assetRank{code: asset, turnover: best})
	}
	sort.Slice(ranks, func(i, j int) bool {
		if ranks[i].turnover != ranks[j].turnover {
			return ranks[i].turnover > ranks[j].turnover
		}
		return ranks[i].code < ranks[j].code
	})
	limit := keepLimit(topAssets)
	if limit == 0 || limit > len(ranks) {
		limit = len(ranks)
	}
	if perAsset <= 0 {
		perAsset = 1
	}
	selected := make(map[string]struct{})
	for i := 0; i < limit; i++ {
		rank := ranks[i]
		take := i < topAssets
		if !take {
			for _, contract := range liveByAsset[rank.code] {
				if _, ok := keep[contract.SecID]; ok {
					take = true
					break
				}
			}
		}
		if !take {
			continue
		}
		contracts := liveByAsset[rank.code]
		sort.Slice(contracts, func(i, j int) bool {
			left, _ := parseTradeDate(contracts[i].LastTradeDate)
			right, _ := parseTradeDate(contracts[j].LastTradeDate)
			if !left.Equal(right) {
				return left.Before(right)
			}
			return contracts[i].SecID < contracts[j].SecID
		})
		for i := 0; i < perAsset && i < len(contracts); i++ {
			selected[contracts[i].SecID] = struct{}{}
		}
	}
	if len(selected) == 0 {
		return nil, fmt.Errorf("no live non-index FORTS contracts found")
	}
	codes := make([]string, 0, len(selected))
	for code := range selected {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes, nil
}

// nearestFutures picks the n nearest live quarterly contracts of every asset,
// in asset order and then by expiry. Calendar spreads, monthly contracts and
// contracts past their last trading day are skipped; the expiry day itself
// still trades. An asset without a live contract is an error: the ISS answer
// is broken, not empty.
func nearestFutures(b block, assets []string, today time.Time, n int) ([]string, error) {
	index := make(map[string]int, len(b.Columns))
	for i, name := range b.Columns {
		index[name] = i
	}
	for _, column := range []string{"SECID", "ASSETCODE", "LASTTRADEDATE"} {
		if _, ok := index[column]; !ok {
			return nil, fmt.Errorf("column %q not found in %v", column, b.Columns)
		}
	}
	type contract struct {
		code   string
		expiry time.Time
	}
	byAsset := make(map[string][]contract)
	day := today.Format(time.DateOnly)
	for _, row := range b.Data {
		if len(row) < len(b.Columns) {
			continue
		}
		code, _ := row[index["SECID"]].(string)
		asset, _ := row[index["ASSETCODE"]].(string)
		last, _ := row[index["LASTTRADEDATE"]].(string)
		if len(code) != 4 || !strings.ContainsRune(quarterlyMonths, rune(code[2])) {
			continue
		}
		if last < day {
			continue
		}
		expiry, err := time.Parse(time.DateOnly, last)
		if err != nil {
			return nil, fmt.Errorf("%s: LASTTRADEDATE %q: %w", code, last, err)
		}
		byAsset[asset] = append(byAsset[asset], contract{code: code, expiry: expiry})
	}
	var codes []string
	for _, asset := range assets {
		contracts := byAsset[asset]
		if len(contracts) == 0 {
			return nil, fmt.Errorf("no live quarterly contract of %s", asset)
		}
		sort.Slice(contracts, func(i, j int) bool { return contracts[i].expiry.Before(contracts[j].expiry) })
		for i := 0; i < n && i < len(contracts); i++ {
			codes = append(codes, contracts[i].code)
		}
	}
	return codes, nil
}

// buildUniverse merges lists into a sorted set without duplicates.
func buildUniverse(lists ...[]string) []string {
	seen := make(map[string]struct{})
	for _, list := range lists {
		for _, code := range list {
			code = strings.TrimSpace(code)
			if code == "" {
				continue
			}
			seen[code] = struct{}{}
		}
	}
	codes := make([]string, 0, len(seen))
	for code := range seen {
		codes = append(codes, code)
	}
	sort.Strings(codes)
	return codes
}

// readUniverse reads a checked-in list; blank lines and comments are ignored.
func readUniverse(path string) ([]string, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var codes []string
	for _, line := range strings.Split(string(data), "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		codes = append(codes, line)
	}
	return codes, nil
}

// writeUniverse atomically replaces the universe file. A failure while
// fetching or writing leaves the existing file untouched, so the exporter
// keeps its last known good subscription list.
func writeUniverse(path string, codes []string) error {
	if len(codes) == 0 {
		return fmt.Errorf("refusing to write empty universe to %s", path)
	}
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".universe-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	body := strings.Join(codes, "\n") + "\n"
	if _, err = tmp.WriteString(body); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func updateChangedMarker(path string, changed bool) error {
	if !changed {
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return err
		}
		return nil
	}
	return os.WriteFile(path, []byte("changed\n"), 0o644)
}

// diffUniverse reports added and removed codes between the checked-in and fresh lists.
func diffUniverse(current, fresh []string) (added, removed []string) {
	currentSet := make(map[string]struct{}, len(current))
	for _, code := range current {
		currentSet[code] = struct{}{}
	}
	freshSet := make(map[string]struct{}, len(fresh))
	for _, code := range fresh {
		freshSet[code] = struct{}{}
		if _, ok := currentSet[code]; !ok {
			added = append(added, code)
		}
	}
	for _, code := range current {
		if _, ok := freshSet[code]; !ok {
			removed = append(removed, code)
		}
	}
	return added, removed
}

func fetchBoard(c *httpClient, url, board string) ([]issRow, error) {
	payload, err := c.getBoard(url)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", board, err)
	}
	rows, err := joinBoardRows(payload, board)
	if err != nil {
		return nil, err
	}
	return rows, nil
}

func main() {
	out := flag.String("out", "deploy/staging/universe-imoex-ofz.txt", "checked-in universe file")
	write := flag.Bool("write", false, "rewrite the universe file from MOEX ISS")
	check := flag.Bool("check", false, "exit non-zero when the checked-in file is stale")
	changedMarker := flag.String("changed-marker", "", "write this marker only when the universe set changed")
	flag.Parse()

	client, err := newHTTPClient()
	if err != nil {
		fmt.Fprintf(os.Stderr, "create MOEX HTTP client: %v\n", err)
		os.Exit(1)
	}
	today := time.Now()

	imoex, err := imoexCodes(client)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read IMOEX constituents: %v\n", err)
		os.Exit(1)
	}
	shareRows, err := fetchBoard(client, tqbrURL, "TQBR")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read TQBR: %v\n", err)
		os.Exit(1)
	}
	ofzRows, err := fetchBoard(client, fmt.Sprintf(bondsURL, "TQOB"), "TQOB")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read TQOB: %v\n", err)
		os.Exit(1)
	}
	corpRows, err := fetchBoard(client, fmt.Sprintf(bondsURL, "TQCB"), "TQCB")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read TQCB: %v\n", err)
		os.Exit(1)
	}
	fxRows, err := fetchBoard(client, fmt.Sprintf(bondsURL, "TQOY"), "TQOY")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read TQOY: %v\n", err)
		os.Exit(1)
	}
	fortsPayload, err := client.getBoard(fortsURL)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read FORTS: %v\n", err)
		os.Exit(1)
	}
	fortsRows, err := joinBoardRows(fortsPayload, "FUT")
	if err != nil {
		fmt.Fprintf(os.Stderr, "read FORTS rows: %v\n", err)
		os.Exit(1)
	}

	previous, err := readUniverse(*out)
	if err != nil && !os.IsNotExist(err) {
		fmt.Fprintf(os.Stderr, "read %s: %v\n", *out, err)
		os.Exit(1)
	}
	previousSet := make(map[string]struct{}, len(previous))
	for _, code := range previous {
		previousSet[code] = struct{}{}
	}

	topShares := selectLiquidShares(shareRows, topStocks, previousSet)
	funds := selectMoneyMarketFunds(shareRows, topMoneyMarketFunds, previousSet)
	ofz := activeBondCodes(ofzRows)
	corpBonds := selectLiquidBonds(corpRows, topCorporateBonds, previousSet)
	fxBonds := selectLiquidBonds(fxRows, topFxBonds, previousSet)
	indexFutures, err := nearestFutures(fortsPayload.Securities, indexFutureAssets, today, futuresPerAsset)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read index futures: %v\n", err)
		os.Exit(1)
	}
	indexFutures = append(indexFutures, fixedFutures...)
	otherFutures, err := selectOtherFutures(fortsRows, append(append([]string{}, indexFutureAssets...), "IMOEX"), today, topOtherFutureAssets, futuresPerAsset, previousSet)
	if err != nil {
		fmt.Fprintf(os.Stderr, "read other futures: %v\n", err)
		os.Exit(1)
	}

	fresh := buildUniverse(imoex, topShares, funds, ofz, corpBonds, fxBonds, indexFutures, otherFutures)
	if len(imoex) < 20 || len(topShares) < 20 {
		fmt.Fprintf(os.Stderr, "TQBR/IMOEX returned too few liquid shares (IMOEX %d, top %d), refusing to write the universe\n", len(imoex), len(topShares))
		os.Exit(1)
	}
	if len(funds) < 3 {
		fmt.Fprintf(os.Stderr, "too few money market funds (%d), refusing to write the universe\n", len(funds))
		os.Exit(1)
	}
	if len(ofz) < 20 || len(corpBonds) < 20 || len(fxBonds) < 5 {
		fmt.Fprintf(os.Stderr, "too few bonds (TQOB %d, TQCB %d, TQOY %d), refusing to write the universe\n", len(ofz), len(corpBonds), len(fxBonds))
		os.Exit(1)
	}
	if len(otherFutures) < 5 {
		fmt.Fprintf(os.Stderr, "too few other futures (%d), refusing to write the universe\n", len(otherFutures))
		os.Exit(1)
	}

	added, removed := diffUniverse(previous, fresh)
	fmt.Printf("IMOEX: %d, top stocks: %d, OFZ TQOB: %d, TQCB: %d, TQOY: %d, index futures: %d, other futures: %d, funds: %d, universe: %d; file %s: %d\n",
		len(imoex), len(topShares), len(ofz), len(corpBonds), len(fxBonds), len(indexFutures), len(otherFutures), len(funds), len(fresh), *out, len(previous))
	for _, code := range added {
		fmt.Printf("+ %s\n", code)
	}
	for _, code := range removed {
		fmt.Printf("- %s\n", code)
	}

	if *write {
		if err = writeUniverse(*out, fresh); err != nil {
			fmt.Fprintf(os.Stderr, "write %s: %v\n", *out, err)
			os.Exit(1)
		}
		if *changedMarker != "" {
			changed := len(previous) == 0 || len(added) > 0 || len(removed) > 0
			if err = updateChangedMarker(*changedMarker, changed); err != nil {
				fmt.Fprintf(os.Stderr, "update changed marker %s: %v\n", *changedMarker, err)
				os.Exit(1)
			}
		}
		fmt.Printf("wrote %s\n", *out)
		return
	}
	if *check && (len(added) > 0 || len(removed) > 0) {
		fmt.Fprintf(os.Stderr, "%s is stale: run make universe-refresh\n", *out)
		os.Exit(1)
	}
}
