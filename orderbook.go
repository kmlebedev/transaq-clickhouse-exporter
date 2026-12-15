package main

import (
	"errors"
	"fmt"
	"math"
	"sort"
)

const (
	orderbookSchemaVersion = uint8(1)

	orderbookKindSnapshot = "snapshot"
	orderbookKindDelta    = "delta"
	orderbookKindGap      = "gap"

	OrderbookSideNone = "none"
	OrderbookSideBid  = "bid"
	OrderbookSideAsk  = "ask"

	orderbookQualityOK       = "ok"
	orderbookQualityEmpty    = "empty"
	orderbookQualityOneSided = "one_sided"
	orderbookQualityCrossed  = "crossed"

	OrderbookReasonRecover              = "recover"
	OrderbookReasonSessionError         = "session_error"
	OrderbookReasonSessionChanged       = "session_changed"
	OrderbookReasonInapplicableDeletion = "inapplicable_deletion"
	OrderbookReasonDeletionPriceMissing = "deletion_price_missing"
	OrderbookReasonInvalidLevel         = "invalid_level"
	OrderbookReasonSeqGap               = "seq_gap"
	OrderbookReasonDiscardedSeqGap      = "discarded_seq_gap"
	OrderbookReasonResnapshotStorm      = "resnapshot_storm"
	OrderbookReasonInsertFailed         = "insert_failed"
)

var (
	errOrderbookInapplicableDeletion = errors.New("inapplicable deletion")
	errOrderbookDeletionPriceMissing = errors.New("deletion price missing")
	errOrderbookInvalidLevel         = errors.New("invalid orderbook level")
)

func orderbookInvalidReason(err error) string {
	switch {
	case errors.Is(err, errOrderbookInapplicableDeletion):
		return OrderbookReasonInapplicableDeletion
	case errors.Is(err, errOrderbookDeletionPriceMissing):
		return OrderbookReasonDeletionPriceMissing
	default:
		return OrderbookReasonInvalidLevel
	}
}

// priceSourceKey is a level identity: source is part of the raw/source-book
// identity, so a deletion must carry both price and source.
type priceSourceKey struct {
	Price  float64
	Source string
}

type orderbookLevelValue struct {
	Qty   int64
	Yield *int32
}

type orderbook struct {
	bids map[priceSourceKey]orderbookLevelValue
	asks map[priceSourceKey]orderbookLevelValue
}

func newOrderbook() orderbook {
	return orderbook{
		bids: make(map[priceSourceKey]orderbookLevelValue),
		asks: make(map[priceSourceKey]orderbookLevelValue),
	}
}

func (b *orderbook) invalidate() {
	b.bids = make(map[priceSourceKey]orderbookLevelValue)
	b.asks = make(map[priceSourceKey]orderbookLevelValue)
}

func validateOrderbookPrice(price float64) error {
	if math.IsNaN(price) || math.IsInf(price, 0) {
		return fmt.Errorf("%w: non-finite price %v", errOrderbookInvalidLevel, price)
	}
	return nil
}

func quoteYieldPtr(level QuoteLevel) (*int32, error) {
	if !level.YieldValid {
		return nil, nil
	}
	if int64(level.Yield) < math.MinInt32 || int64(level.Yield) > math.MaxInt32 {
		return nil, fmt.Errorf("%w: yield %d out of Int32 range", errOrderbookInvalidLevel, level.Yield)
	}
	value := int32(level.Yield)
	return &value, nil
}

// applySnapshot replaces the book with a full snapshot. Deletion markers are
// not valid in a full frame and invalidate the book conservatively.
func (b *orderbook) applySnapshot(levels []QuoteLevel) error {
	next := newOrderbook()
	for i, level := range levels {
		if level.Buy == 0 && level.Sell == 0 {
			continue
		}
		if err := validateOrderbookPrice(level.Price); err != nil {
			return fmt.Errorf("level %d: %w", i, err)
		}
		yield, err := quoteYieldPtr(level)
		if err != nil {
			return fmt.Errorf("level %d: %w", i, err)
		}
		key := priceSourceKey{Price: level.Price, Source: level.Source}
		for _, side := range []struct {
			bid bool
			qty int64
		}{
			{bid: true, qty: level.Buy},
			{bid: false, qty: level.Sell},
		} {
			if side.qty == 0 {
				continue
			}
			if side.qty < 0 {
				if side.qty == -1 {
					return fmt.Errorf("level %d: %w: deletion marker in snapshot", i, errOrderbookInapplicableDeletion)
				}
				return fmt.Errorf("level %d: %w: negative qty %d", i, errOrderbookInvalidLevel, side.qty)
			}
			value := orderbookLevelValue{Qty: side.qty, Yield: yield}
			if side.bid {
				next.bids[key] = value
			} else {
				next.asks[key] = value
			}
		}
	}
	b.bids, b.asks = next.bids, next.asks
	return nil
}

// applyDelta upserts levels and applies source-aware deletions atomically: on
// any error the book is left untrusted and the caller invalidates it.
func (b *orderbook) applyDelta(levels []QuoteLevel) error {
	if b.bids == nil {
		b.bids = make(map[priceSourceKey]orderbookLevelValue)
	}
	if b.asks == nil {
		b.asks = make(map[priceSourceKey]orderbookLevelValue)
	}
	next := newOrderbook()
	for key, value := range b.bids {
		next.bids[key] = value
	}
	for key, value := range b.asks {
		next.asks[key] = value
	}
	for i, level := range levels {
		if level.Buy == 0 && level.Sell == 0 {
			continue
		}
		if err := validateOrderbookPrice(level.Price); err != nil {
			return fmt.Errorf("level %d: %w", i, err)
		}
		key := priceSourceKey{Price: level.Price, Source: level.Source}
		for _, side := range []struct {
			bid   bool
			qty   int64
			label string
		}{
			{bid: true, qty: level.Buy, label: OrderbookSideBid},
			{bid: false, qty: level.Sell, label: OrderbookSideAsk},
		} {
			if side.qty == 0 {
				continue
			}
			if side.qty < 0 {
				if side.qty != -1 {
					return fmt.Errorf("level %d: %w: negative %s qty %d", i, errOrderbookInvalidLevel, side.label, side.qty)
				}
				if level.Price <= 0 {
					return fmt.Errorf("level %d: %w: %s deletion price %v", i, errOrderbookDeletionPriceMissing, side.label, level.Price)
				}
				target := next.bids
				if !side.bid {
					target = next.asks
				}
				if _, ok := target[key]; !ok {
					if level.Source == "" {
						// R_QUOTES snapshots are depth-limited (live prod: 20 levels
						// per side) and the server may send a deletion for a level
						// outside that view. Deleting an absent normal level is
						// idempotent; keep the raw row without invalidating the book.
						continue
					}
					return fmt.Errorf("level %d: %w: %s level price=%v source=%q not found", i, errOrderbookInapplicableDeletion, side.label, level.Price, level.Source)
				}
				delete(target, key)
				continue
			}
			yield, err := quoteYieldPtr(level)
			if err != nil {
				return fmt.Errorf("level %d: %w", i, err)
			}
			value := orderbookLevelValue{Qty: side.qty, Yield: yield}
			if side.bid {
				next.bids[key] = value
			} else {
				next.asks[key] = value
			}
		}
	}
	b.bids, b.asks = next.bids, next.asks
	return nil
}

func aggregateOrderbookSide(levels map[priceSourceKey]orderbookLevelValue) ([]float64, []int64) {
	if len(levels) == 0 {
		return []float64{}, []int64{}
	}
	totals := make(map[float64]int64, len(levels))
	for key, level := range levels {
		if level.Qty <= 0 {
			continue
		}
		totals[key.Price] += level.Qty
	}
	prices := make([]float64, 0, len(totals))
	for price, qty := range totals {
		if qty > 0 {
			prices = append(prices, price)
		}
	}
	sort.Float64s(prices)
	qtys := make([]int64, len(prices))
	for i, price := range prices {
		qtys[i] = totals[price]
	}
	return prices, qtys
}

// snapshotArrays renders the source-aggregated arrays and the quality of the
// current book. Empty, one-sided and crossed/locked books are preserved with a
// quality reason instead of producing a zero spread.
func (b *orderbook) snapshotArrays() (bidPx []float64, bidQty []int64, askPx []float64, askQty []int64, quality, reason string) {
	bidPx, bidQty = aggregateOrderbookSide(b.bids)
	askPx, askQty = aggregateOrderbookSide(b.asks)
	// Bids are sorted descending, asks ascending.
	for i, j := 0, len(bidPx)-1; i < j; i, j = i+1, j-1 {
		bidPx[i], bidPx[j] = bidPx[j], bidPx[i]
		bidQty[i], bidQty[j] = bidQty[j], bidQty[i]
	}
	switch {
	case len(bidPx) == 0 && len(askPx) == 0:
		return bidPx, bidQty, askPx, askQty, orderbookQualityEmpty, "empty_book"
	case len(bidPx) == 0:
		return bidPx, bidQty, askPx, askQty, orderbookQualityOneSided, "missing_bid"
	case len(askPx) == 0:
		return bidPx, bidQty, askPx, askQty, orderbookQualityOneSided, "missing_ask"
	case bidPx[0] >= askPx[0]:
		return bidPx, bidQty, askPx, askQty, orderbookQualityCrossed, "best_bid_gte_best_ask"
	default:
		return bidPx, bidQty, askPx, askQty, orderbookQualityOK, ""
	}
}
