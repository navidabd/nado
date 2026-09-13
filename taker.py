"""
Taker strategy - NEWLY ADDED to this Python project (it didn't exist
here before this pass). Faithful port of
crates/trader/pricing/src/taker.rs, verified line-by-line against that
source, not from memory.

Fires a single IOC (immediate-or-cancel) order when the one-sided edge
- fair value vs the venue's own real best bid/ask, NOT the mid-based
edge the maker strategy uses - clears a threshold. This is genuinely
opportunistic, spread-crossing behavior that runs on top of (not
instead of) the maker's resting quotes.

STATUS / WARNING: in the real production config this was ported from,
`taker.enabled` was false and `max_taker_notional` was 0.0 - this
strategy has NO live track record behind it, unlike the maker matrix.
config.TAKER_ENABLED defaults to False for exactly this reason -
evaluate it deliberately (in isolation, with its own small size)
before trusting it.

DECIBEL-SPECIFIC WARNING: every fire here is its own on-chain
transaction - real gas cost, and it counts against your API rate
limit. The checks below gate the SIZE of an order, not how often one
can fire - if edge stays elevated for several consecutive cycles, this
will submit a brand new IOC order every single cycle it stays above
threshold. That's a non-issue on a venue where orders are free and
instant (what this was originally built against); it is not free here.
No cooldown/dedup has been added on purpose, since you said you want
to evaluate whether taker is worth it at all before deciding how it
should specifically behave on Decibel. A simple next step, if you
decide taker is worth pursuing: don't fire again within N seconds of
the last taker attempt (win or lose), independent of whether edge is
still elevated.

DEPTH CAVEAT: the liquidity check below depends on
orderbook_ws.OrderbookListener.get_depth(), which is new in this pass
and stores full order-book levels, not just top-of-book. Like the
existing fill-parsing in orderbook_ws.py, the per-level "size" field
name has NOT been confirmed against a real Decibel depth message yet -
see get_depth()'s docstring. Verify it against a real message before
enabling taker for real capital.
"""

from typing import List, Optional, Tuple

import config
from strategy import Order, ceil_to_step, floor_to_step


def buy_edge_bps(fair_bid: float, venue_best_ask: float) -> float:
    """Positive when the venue's real best ask is cheap relative to our
    fair-value bid estimate - a buy opportunity. Deliberately NOT the
    maker's mid-based signed_edge_bps - this compares against the real,
    immediately-tradeable top-of-book price on one side only, exactly
    as the original does."""
    return ((fair_bid / venue_best_ask) - 1.0) * 10_000.0


def sell_edge_bps(fair_ask: float, venue_best_bid: float) -> float:
    """Positive when the venue's real best bid is rich relative to our
    fair-value ask estimate - a sell opportunity."""
    return ((venue_best_bid / fair_ask) - 1.0) * 10_000.0


def _edge_fraction(edge_bps: float) -> float:
    span = config.TAKER_FULL_SIZE_EDGE_BPS - config.TAKER_REQUIRED_EDGE_BPS
    if span <= 0:
        return 1.0
    return max(0.0, min(1.0, (edge_bps - config.TAKER_REQUIRED_EDGE_BPS) / span))


def _inventory_multiplier(projected_position: float, max_abs_position_notional: float,
                           is_buy: bool, price: float) -> float:
    """Shrinks same-side size when already positioned that way; can
    boost up to 2x when the trade would close against the existing
    position (i.e. take profit / de-risk faster when the signal
    strongly agrees with flattening)."""
    if max_abs_position_notional <= 0 or price <= 0:
        position_ratio = 0.0
    else:
        position_ratio = max(-1.0, min(1.0, (projected_position * price) / max_abs_position_notional))
    direction = 1.0 if is_buy else -1.0
    return max(0.0, min(2.0, 1.0 - (direction * position_ratio)))


def cumulative_size_through_price(levels: List[Tuple[float, float]], limit_price: float, is_buy: bool) -> float:
    """levels must be sorted BEST PRICE FIRST (asks ascending, bids
    descending) - the same convention orderbook_ws.py stores depth in
    and the same order Decibel's own depth topic already sends best
    bid/ask in (index 0 = best). Mirrors the original's take_while walk
    - stops at the first level past the limit rather than filtering the
    whole book, so it assumes sorted input; an unsorted list will give
    a wrong (too-low) answer silently."""
    total = 0.0
    for price, size in levels:
        if is_buy:
            if price > limit_price:
                break
        else:
            if price < limit_price:
                break
        total += size
    return total


def decide_taker(
    fair_bid: float,
    fair_ask: float,
    best_bid: float,
    best_ask: float,
    bid_depth: List[Tuple[float, float]],
    ask_depth: List[Tuple[float, float]],
    projected_position: float,
    max_position_notional: float,
    max_taker_notional: float,
    tick_size: float,
    lot_size: float,
    min_size: float,
) -> Tuple[Optional[Order], float, float]:
    """Returns (order, stronger_edge_bps, edge_fraction). order is None
    if nothing fires this cycle (edge_fraction/stronger_edge_bps are
    0.0 in that case - not meaningful, just present so callers can
    always unpack 3 values). Never rests - the caller doesn't need to
    track it between cycles the way maker orders are tracked.

    stronger_edge_bps / edge_fraction: ADDED so the caller can log
    them. This was a real, identified gap: unlike the maker path
    (which logs edge_bps/distance_ratio every cycle), taker fired with
    no record of HOW STRONG the edge was when it did - making it
    impossible to check whether stronger-signal taker fires actually
    perform better than barely-qualifying ones (the exact question
    that came up when analyzing a real session - 47 of 53 entries that
    day were taker, and none of them had a usable edge-intensity
    number to bucket by). edge_fraction is the direct taker analogue
    of the maker's edge_score - it's literally what the order's size
    was scaled by, same role, same [0,1] range, so it's the right
    number to compare against maker's distance_ratio-based buckets
    later even though the two are computed differently.

    min_size: the exchange's real minimum tradeable size - NOT the
    same as lot_size (the size increment/granularity). Confirmed as a
    real, distinct gap in a live session: a size floored to a valid
    lot could still be below min_size, and got rejected outright
    (ESIZE_NOT_RESPECTING_MIN_SIZE) - a wasted transaction. Unlike a
    reduce-only order, a taker order can't safely be bumped up to
    min_size to route around this (reduce-only orders can never fill
    for more than the real position regardless of requested size -
    that guarantee doesn't apply here, so inflating size would create
    real, unwanted exposure). The correct fix is to simply not fire
    when the edge-scaled size would land below min_size."""
    if not config.TAKER_ENABLED or max_taker_notional <= 0:
        return None, 0.0, 0.0

    b_edge = buy_edge_bps(fair_bid, best_ask)
    s_edge = sell_edge_bps(fair_ask, best_bid)

    if (b_edge > config.TAKER_REQUIRED_EDGE_BPS and s_edge > config.TAKER_REQUIRED_EDGE_BPS
            and abs(b_edge - s_edge) <= 1e-9):
        return None, 0.0, 0.0  # ambiguous - both sides clear threshold equally, skip rather than guess

    is_buy = b_edge >= s_edge
    stronger_edge = b_edge if is_buy else s_edge
    edge_headroom_bps = stronger_edge - config.TAKER_REQUIRED_EDGE_BPS
    if edge_headroom_bps <= 0:
        return None, 0.0, 0.0

    edge_fraction = _edge_fraction(stronger_edge)
    if edge_fraction <= 0:
        return None, 0.0, 0.0

    if is_buy:
        limit_price = ceil_to_step(best_ask * (1.0 + edge_headroom_bps / 10_000.0), tick_size)
    else:
        limit_price = floor_to_step(best_bid * (1.0 - edge_headroom_bps / 10_000.0), tick_size)
    if limit_price <= 0:
        return None, 0.0, 0.0

    depth_levels = ask_depth if is_buy else bid_depth
    depth_size = cumulative_size_through_price(depth_levels, limit_price, is_buy)
    if depth_size < lot_size:
        return None, 0.0, 0.0

    projected_notional = projected_position * limit_price
    if is_buy:
        position_headroom_notional = max_position_notional - projected_notional
    else:
        position_headroom_notional = max_position_notional + projected_notional
    position_headroom = position_headroom_notional / limit_price
    if position_headroom < lot_size:
        return None, 0.0, 0.0

    inv_mult = _inventory_multiplier(projected_position, max_position_notional, is_buy, limit_price)
    target_notional = min(
        max_taker_notional * edge_fraction * inv_mult,
        max_taker_notional,
        depth_size * limit_price,
        position_headroom * limit_price,
    )
    if target_notional <= 0:
        return None, 0.0, 0.0

    size = floor_to_step(target_notional / limit_price, lot_size)
    if size < lot_size or size < min_size:
        return None, 0.0, 0.0

    return Order(is_buy, limit_price, size, False), stronger_edge, edge_fraction