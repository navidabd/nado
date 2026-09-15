"""
Core strategy logic - mean-reversion market making.

Everything here is a pure function of its inputs, with zero network
dependency, so it can be fully tested offline with synthetic data
before ever touching a live account.

The idea, in plain terms: track a smoothed "fair value" of the real
order book (see fair_value.py - EmaFairValue, fed by Binance's live
best bid/ask). When the live price drifts far enough away from that
smoothed value (more than `entry_threshold_bps`), assume it's a
temporary deviation likely to revert, and quote on the side that
profits if it does. How far past the threshold it is controls how big
to size the order. Once in a position, keep managing it based on
whether the signal still agrees with holding it, has gone flat, or has
reversed - see `decide()` below for the full 3x3 matrix.

CHANGES IN THIS PASS (re-verified line-by-line against
crates/trader/pricing/src/maker.rs, not from memory):

1. MATRIX FIX - two of the nine (edge_regime x inventory_regime) cases
   were incomplete. `(Positive, Long)` and `(Negative, Short)` are
   "signal still agrees with an existing position" cases: the original
   quotes BOTH a fresh, primary-sized order adding to the winning
   position AND a patient (untightened) exit order sized to the
   existing position, simultaneously. This file previously only
   quoted the exit leg. Both legs are now present.

2. SIZING RAMP RESTORED - `edge_score` is now measured relative to the
   entry threshold (a ratio), not against a flat, invented bps
   constant, and `primary_size` now runs that through the original's
   geometric decay curve (concave ramp, not linear) driven by
   config.DIRECTIONAL_STRONG_EDGE_SCORE / config.DELTA_SKEW_SLOPE.

3. REDUCTION SPREAD RESTORED - `reduction_spread_bps` / `markout_ratio`
   now match the original's formula (bps-based markout normalized
   against config.CORRECTOR_POSITION_MAX_MARKOUT_BPS, profitable side
   compressed via sqrt, then the same geometric decay as #2) instead
   of the previous unrelated `1/(1+sqrt(x))` approximation. This
   wasn't separately and explicitly agreed on, but it shares the exact
   same decay mechanism being restored for #2, so leaving it on the
   old, different formula would have left two directly-coupled pieces
   of the same mechanism inconsistent with each other.

4. REDUCE-ONLY SIZING now accounts for orders still in flight
   (`pending_entry_size` in `cap_reduction_size`) - see that function's
   docstring. This is the "known inventory + what we don't yet know
   was picked up or not" approach from the design discussion, needed
   because Decibel's confirmation latency means the locally-tracked
   position can't always be trusted to be exactly current the moment a
   reduce-only order needs to be sized - unlike the original, which
   could trust its own locally-tracked state and self-cap against it
   directly.

Everything else (spread computation, hysteresis, matrix structure
otherwise, headroom capping, margin capping, requote logic) is
unchanged from before and was already re-verified as faithful.
"""

import math
from dataclasses import dataclass
from typing import Optional

import config


def floor_to_step(value: float, step: float) -> float:
    if step is None or step <= 0:
        return value
    return math.floor(value / step) * step


def ceil_to_step(value: float, step: float) -> float:
    if step is None or step <= 0:
        return value
    return math.ceil(value / step) * step


def geometric_remaining_fraction(normalized_value: float, slope: float) -> float:
    """(1 - clamp(x, 0, 1)) ** slope - the original's GeometricDecay.
    remaining_fraction. Used both for the sizing ramp (progress toward
    full size) and for the reduction-spread markout compression."""
    ratio = max(0.0, min(1.0, normalized_value))
    return (1.0 - ratio) ** slope


def spread_bps_from_fair(fair_bid: float, fair_ask: float) -> float:
    """fair_spread_bps, exactly as the original computes it: the gap
    between the two EMA-smoothed sides of EmaFairValue, clamped into
    [MIN_SPREAD_BPS, MAX_SPREAD_BPS]."""
    mid = (fair_bid + fair_ask) / 2.0
    if mid <= 0:
        return config.MIN_SPREAD_BPS
    raw = ((fair_ask - fair_bid) / mid) * 10_000.0
    return max(config.MIN_SPREAD_BPS, min(config.MAX_SPREAD_BPS, raw))


def signed_edge_bps(fair_price: float, venue_price: float) -> float:
    """Positive = price sitting below its own recent trend (buy signal).
    Negative = price sitting above its own recent trend (sell signal)."""
    return ((fair_price / venue_price) - 1.0) * 10_000.0


def entry_threshold_bps(spread_bps: float) -> float:
    return max(
        config.DIRECTIONAL_EDGE_FLOOR_BPS,
        config.DIRECTIONAL_EDGE_SPREAD_MULT * spread_bps,
    )


def classify_edge_regime(edge_bps: float, threshold_bps: float, last_bias: str) -> tuple:
    """Ternary classification with hysteresis, faithfully ported from
    the original (crates/trader/pricing/src/maker.rs). Once already
    biased toward a side, the *exit* threshold is narrower
    (threshold * DIRECTIONAL_HYSTERESIS_RATIO) than the *entry*
    threshold used to newly enter a side - this deliberately makes it
    harder to flip back to Neutral right at the boundary than it was
    to enter in the first place, damping flip-flopping.

    Returns (new_regime, new_bias) - new_bias must be persisted by the
    caller and passed back in as last_bias on the next call, exactly
    like the original's stateful `MakerStrategyState`."""
    exit_band = threshold_bps * config.DIRECTIONAL_HYSTERESIS_RATIO

    if last_bias == "Bid":
        if edge_bps >= exit_band:
            regime = "Positive"
        elif edge_bps <= -threshold_bps:
            regime = "Negative"
        else:
            regime = "Neutral"
    elif last_bias == "Ask":
        if edge_bps <= -exit_band:
            regime = "Negative"
        elif edge_bps >= threshold_bps:
            regime = "Positive"
        else:
            regime = "Neutral"
    else:  # Neutral
        if edge_bps >= threshold_bps:
            regime = "Positive"
        elif edge_bps <= -threshold_bps:
            regime = "Negative"
        else:
            regime = "Neutral"

    new_bias = {"Positive": "Bid", "Negative": "Ask", "Neutral": "Neutral"}[regime]
    return regime, new_bias


def classify_inventory_regime(position: float) -> str:
    if position > 1e-9:
        return "Long"
    if position < -1e-9:
        return "Short"
    return "Flat"


def edge_score(edge_bps: float, threshold_bps: float) -> float:
    """Normalizes raw edge into a dimensionless score, RELATIVE TO THE
    THRESHOLD (not a flat bps constant - that was an earlier
    approximation that doesn't match the original).

    Returns 0.0 inside the threshold. Otherwise
    (|edge| - threshold) / threshold - i.e. how many multiples of the
    entry threshold the edge has pushed past it. An edge score of 2.0
    means the edge is 3x the entry threshold."""
    edge_mag = abs(edge_bps)
    if threshold_bps <= 0 or edge_mag <= threshold_bps:
        return 0.0
    return (edge_mag - threshold_bps) / threshold_bps


def primary_size(full_size: float, score: float, lot_size: float = 0.0) -> float:
    """Scales full_size down according to edge score and geometric
    decay - restored to match the original's primary_maker_size
    exactly:

      progress   = clamp(score / DIRECTIONAL_STRONG_EDGE_SCORE, 0, 1)
      ramp_frac  = 1 - geometric_remaining_fraction(progress, DELTA_SKEW_SLOPE)
      size_frac  = MIN_SIZE_FRAC + (1 - MIN_SIZE_FRAC) * ramp_frac

    Result is floored to lot_size and then clamped into
    [lot_size, full_size] - matching the original, this means the
    result is NEVER smaller than one lot once full_size itself clears
    one lot (guaranteed by the full_size < lot_size guard in decide()),
    even at score=0 (MIN_SIZE_FRAC floor)."""
    if config.DIRECTIONAL_STRONG_EDGE_SCORE <= 0:
        progress = 1.0
    else:
        progress = max(0.0, min(1.0, score / config.DIRECTIONAL_STRONG_EDGE_SCORE))
    ramp_frac = 1.0 - geometric_remaining_fraction(progress, config.DELTA_SKEW_SLOPE)
    size_frac = config.MIN_SIZE_FRAC + (1.0 - config.MIN_SIZE_FRAC) * ramp_frac
    scaled = full_size * size_frac
    if lot_size > 0:
        scaled = floor_to_step(scaled, lot_size)
        scaled = max(lot_size, min(scaled, full_size))
    else:
        scaled = max(0.0, min(scaled, full_size))
    return scaled


def markout_ratio(fair_price: float, entry_price: Optional[float], position: float) -> float:
    """Normalized [0, 1] ratio of how far fair price has moved from the
    position's entry price, relative to CORRECTOR_POSITION_MAX_MARKOUT_BPS.
    Restored to match the original: a PROFITABLE markout (fair price
    better than entry, in the position's favor) is compressed with
    sqrt() so favorable unrealized PnL doesn't kill the reduction quote
    outright; an unprofitable markout uses the raw bps directly, so an
    urgent exit gets urgent (tight) pricing faster."""
    if entry_price is None or entry_price <= 0 or position == 0.0:
        return 0.0

    markout_bps = abs(fair_price - entry_price) / entry_price * 10_000.0
    if markout_bps <= 0.0:
        return 0.0

    is_profitable = (position > 0.0 and fair_price >= entry_price) or \
                    (position < 0.0 and fair_price <= entry_price)
    effective_bps = min(math.sqrt(markout_bps), markout_bps) if is_profitable else markout_bps

    if config.CORRECTOR_POSITION_MAX_MARKOUT_BPS <= 0:
        return 1.0
    return max(0.0, min(1.0, effective_bps / config.CORRECTOR_POSITION_MAX_MARKOUT_BPS))


def reduction_spread_bps(base_spread_bps: float, markout_ratio_value: float) -> float:
    """Tighter than the base spread, and tighter still the further the
    position has moved from its entry price. Restored to use the same
    geometric decay as the sizing ramp (previously used an unrelated
    1/(1+sqrt(x)) formula with no connection to config at all)."""
    return base_spread_bps * geometric_remaining_fraction(markout_ratio_value, config.DELTA_SKEW_SLOPE)


@dataclass
class Order:
    is_buy: bool
    price: float
    size: float
    reduce_only: bool


@dataclass
class Decision:
    edge_regime: str
    inventory_regime: str
    signed_edge_bps: float
    entry_threshold_bps: float
    new_bias: str  # persist this and pass back in as last_bias next cycle
    bid: Optional[Order]
    ask: Optional[Order]


def cap_reduction_size(proposed_size: float, reducible_size: float,
                        lot_size: float = 0.0, pending_entry_size: float = 0.0) -> float:
    """Caps a reduction order to what's safe to request - returns 0.0
    (never negative) when nothing should be quoted.

    reducible_size = last-known/confirmed position magnitude.

    pending_entry_size = size of an entry-side order (same direction as
    the position being reduced) that's still resting, or not yet
    confirmed cancelled/filled - i.e. size we genuinely don't know has
    landed yet. Added ON TOP of reducible_size (never used to shrink
    it), so the reduce-only order we send is sized generously enough to
    fully close the position even if that pending fill already
    happened. If it hasn't, the venue's reduce-only guarantee still
    only closes what's really resting there - so oversizing here costs
    nothing and only protects against a latency-driven undercount.

    This replaces relying on an exact locally-tracked number the way
    the original Rust source's cap_reduction_size could safely do -
    that assumption doesn't hold on Decibel, where confirmation
    latency means the "true" current size genuinely isn't always known
    at the moment a reduce-only order needs to be sized. See point 6 of
    the design discussion this was worked out in."""
    safe_target = reducible_size + max(pending_entry_size, 0.0)
    capped = min(proposed_size, safe_target)
    if lot_size > 0:
        capped = floor_to_step(capped, lot_size)
    return max(capped, 0.0)


def decide(
    fair_bid: float,
    fair_ask: float,
    venue_price: float,
    position: float,
    entry_price: Optional[float],
    max_notional_usd: float,
    last_bias: str = "Neutral",
    lot_size: float = 0.0,
    min_size: float = 0.0,
    pending_entry_size: float = 0.0,
) -> Decision:
    """The full decision for one cycle: what (if anything) to quote on
    each side, given current fair book, live price, current position,
    and the previous cycle's directional bias (for hysteresis).
    Mirrors the original Rust maker's 3x3 matrix of
    (edge_regime x inventory_regime).

    max_notional_usd: CHANGED IN THIS PASS - was read internally from
    a single global config.MAX_MAKER_NOTIONAL_USD; now passed in
    explicitly, since it's per-market now (config.MARKET_MAX_NOTIONAL_
    USD). This is also the SAME ceiling used for the cumulative
    position cap (see main.py's cap_entry_to_position_headroom call) -
    collapsed into one number by request, replacing what used to be
    two separate, confusingly-ordered values (a single order's cap
    that was, oddly, bigger than the whole position's cap). Keeps this
    function a genuinely pure function of its inputs, matching this
    file's own stated design intent.

    pending_entry_size: see cap_reduction_size's docstring. Pass the
    size of any currently-resting (or not-yet-confirmed-gone) entry
    order on the side that matches the CURRENT position's direction
    (e.g. a still-resting bid if long) - 0.0 if none, or if flat.
    main.py computes this from its own Resting/BulkResting state,
    since strategy.py has no visibility into that by design (kept a
    pure function of its inputs, per this file's original design
    intent)."""
    fair_price = (fair_bid + fair_ask) / 2.0
    spread_bps = spread_bps_from_fair(fair_bid, fair_ask)
    edge = signed_edge_bps(fair_price, venue_price)
    threshold = entry_threshold_bps(spread_bps)
    edge_regime, new_bias = classify_edge_regime(edge, threshold, last_bias)
    inventory_regime = classify_inventory_regime(position)
    score = edge_score(edge, threshold)

    full_size = venue_price and (max_notional_usd / venue_price) or 0.0
    if lot_size > 0:
        full_size = floor_to_step(full_size, lot_size)

    if full_size < lot_size:
        # Not enough notional for even one lot at the current price -
        # mirrors the original's full_maker_size < lot_size early exit.
        # Bias has already been updated above (classify_edge_regime),
        # matching the original's ordering exactly.
        return Decision(edge_regime, inventory_regime, edge, threshold, new_bias, None, None)

    primary_size_val = primary_size(full_size, score, lot_size)
    reducible_size = abs(position)
    markout = markout_ratio(fair_price, entry_price, position)
    red_spread = reduction_spread_bps(spread_bps, markout)

    base_bid_price = venue_price * (1.0 - spread_bps / 10_000.0)
    base_ask_price = venue_price * (1.0 + spread_bps / 10_000.0)
    reduction_bid_price = venue_price * (1.0 - red_spread / 10_000.0)
    reduction_ask_price = venue_price * (1.0 + red_spread / 10_000.0)

    # Reduction orders are always proposed at full_size first (never
    # edge-scaled down), then capped to what's actually
    # reducible+pending - matching the original exactly. This also
    # fixes a real gap the previous version had: without capping to
    # full_size first, a position bigger than max_notional_usd
    # would try to exit entirely in a single oversized order,
    # ignoring your own per-order sizing intent.
    # Now it exits up to that much per cycle and continues over
    # multiple cycles if the position is bigger than that.
    full_reduction_size = cap_reduction_size(full_size, reducible_size, lot_size, pending_entry_size)

    # Prepositioned quotes for Neutral+Flat: a DELIBERATE, previously
    # agreed departure from the original (which quotes nothing here and
    # only reacts after a threshold crossing is detected). Unchanged
    # from before, and unaffected by the formula restorations above
    # except that it now naturally uses the corrected MIN_SIZE_FRAC
    # floor (score=0) rather than the old approximation.
    preposition_bid_price = fair_price / (1.0 + threshold / 10_000.0)
    preposition_ask_price = fair_price / (1.0 - threshold / 10_000.0)
    preposition_size = primary_size(full_size, 0.0, lot_size)

    bid: Optional[Order] = None
    ask: Optional[Order] = None

    key = (edge_regime, inventory_regime)

    if key == ("Positive", "Flat"):
        bid = Order(True, base_bid_price, primary_size_val, False)

    elif key == ("Positive", "Long"):
        # Thesis still favors holding - press the winner (fresh,
        # primary-sized bid at the normal spread) while simultaneously
        # resting a patient (NOT tightened) exit at the normal spread,
        # sized to the whole existing position. Both legs at once -
        # this was the missing leg flagged and fixed in this pass.
        bid = Order(True, base_bid_price, primary_size_val, False)
        if full_reduction_size > 0:
            ask = Order(False, base_ask_price, full_reduction_size, True)

    elif key == ("Positive", "Short"):
        # Thesis has flipped against the short - close it, and be
        # willing to go further into a fresh long if the market allows
        # (not reduce_only - can flip straight through flat).
        bid = Order(True, reduction_bid_price, primary_size_val, False)

    elif key == ("Negative", "Flat"):
        ask = Order(False, base_ask_price, primary_size_val, False)

    elif key == ("Negative", "Short"):
        # Mirror of (Positive, Long): press the winning short with a
        # fresh primary-sized ask, while resting a patient exit bid at
        # the normal spread sized to the whole position. Also
        # previously missing the primary leg.
        if full_reduction_size > 0:
            bid = Order(True, base_bid_price, full_reduction_size, True)
        ask = Order(False, base_ask_price, primary_size_val, False)

    elif key == ("Negative", "Long"):
        ask = Order(False, reduction_ask_price, primary_size_val, False)

    elif key == ("Neutral", "Long"):
        # No more directional conviction - actively (urgently) exit.
        if full_reduction_size > 0:
            ask = Order(False, reduction_ask_price, full_reduction_size, True)

    elif key == ("Neutral", "Short"):
        if full_reduction_size > 0:
            bid = Order(True, reduction_bid_price, full_reduction_size, True)

    elif key == ("Neutral", "Flat"):
        bid = Order(True, preposition_bid_price, preposition_size, False)
        ask = Order(False, preposition_ask_price, preposition_size, False)

    if lot_size > 0:
        if bid is not None:
            bid.size = round(bid.size / lot_size) * lot_size
            if bid.size <= 0:
                bid = None
        if ask is not None:
            ask.size = round(ask.size / lot_size) * lot_size
            if ask.size <= 0:
                ask = None

    # A reduce-only order below the exchange's min_size gets rejected
    # outright (confirmed directly - ESIZE_NOT_RESPECTING_MIN_SIZE, 203
    # times in one real session before this fix). Since reduce-only
    # orders can never fill for more than the actual position
    # regardless of their requested size ("will never flip your
    # position... caps execution at your current size" - Decibel's own
    # guarantee), it's safe to request more than min_size even when the
    # real remaining position is smaller - the order rests at a valid
    # size, but can only ever actually close the real (smaller) amount
    # when it fills. Bumping to 2x min_size rather than exactly min_size
    # for extra margin against any rounding/precision edge case at the
    # boundary - still just as safe either way, reduce_only is what
    # actually protects against over-execution, not this margin. This
    # only applies to reduce-only orders - bumping a fresh entry
    # order's size this way would create real, unwanted extra exposure,
    # which the reduce-only guarantee doesn't cover.
    if min_size > 0:
        floor = min_size * 2.0
        if bid is not None and bid.reduce_only and bid.size < floor:
            bid.size = floor
        if ask is not None and ask.reduce_only and ask.size < floor:
            ask.size = floor

    return Decision(edge_regime, inventory_regime, edge, threshold, new_bias, bid, ask)


def apply_margin_cap(bid: Optional[Order], ask: Optional[Order],
                      current_margin_used: float, max_allowed_margin: float,
                      leverage: float, lot_size: float = 0.0) -> tuple:
    """NOT CALLED BY main.py AS OF THIS PASS - margin-based auto-
    capping was removed by request in favor of relying purely on the
    per-market notional ceiling (config.MARKET_MAX_NOTIONAL_USD),
    sized manually with each market's own leverage in mind. Left here,
    still fully working and tested, in case you want to turn margin-
    based capping back on later - nothing else in this file depends on
    it being called.

    Scales down (or drops) bid/ask so combined MARGIN usage -
    whatever's already committed plus these two orders, converted from
    notional via leverage - never exceeds max_allowed_margin. Reduce-
    only orders are exempt, since they only ever shrink exposure,
    never grow it - the cap only needs to constrain orders that add
    new margin usage.

    CHANGED IN THIS PASS: takes max_allowed_margin directly now,
    computed by the caller, instead of taking `equity` and reading a
    global config percentage internally. This is what makes
    a real per-market "walled" allocation possible: main.py now
    computes each market's own dedicated slice
    (equity * config.MARKET_MARGIN_ALLOCATION_PCT[market_name]) and
    passes THAT in - this function itself doesn't need to know or care
    whether the budget it's given is a shared pool or one market's own
    slice, which also makes it a genuinely pure function of its inputs
    again, matching this file's own design intent.

    Margin, not notional: max_allowed_margin and current_margin_used
    are both in MARGIN dollars (collateral actually tied up = notional
    / leverage), not raw position notional/volume - that's the
    separate, independent cap in config.MAX_POSITION_NOTIONAL_USD /
    cap_entry_to_position_headroom. The two are related (same margin
    dollars buys more notional at higher leverage) but are not the
    same number and are enforced completely separately.

    Both sides are scaled together (not independently), since margin
    is shared across both when they rest simultaneously - fits with
    room for both, or scales both down proportionally, or drops
    non-reduce-only sides entirely if there's no budget left at all."""
    remaining_budget = max_allowed_margin - current_margin_used

    def is_capped(order):
        return order is not None and not order.reduce_only

    if remaining_budget <= 0:
        return (bid if not is_capped(bid) else None,
                ask if not is_capped(ask) else None)

    bid_notional = (bid.price * bid.size) if is_capped(bid) else 0.0
    ask_notional = (ask.price * ask.size) if is_capped(ask) else 0.0
    total_new_margin = (bid_notional + ask_notional) / leverage

    if total_new_margin <= remaining_budget:
        return (bid, ask)  # fits within budget as-is

    scale = remaining_budget / total_new_margin

    def scaled(order):
        if not is_capped(order):
            return order
        new_size = order.size * scale
        if lot_size > 0:
            new_size = round(new_size / lot_size) * lot_size
        if new_size <= 0:
            return None
        return Order(order.is_buy, order.price, new_size, order.reduce_only)

    return (scaled(bid), scaled(ask))


def cap_entry_to_position_headroom(order: Optional[Order], current_position_notional: float,
                                    max_position_notional: float, lot_size: float = 0.0) -> Optional[Order]:
    """Caps a proposed fresh-entry order so the total, cumulative
    position (existing + this order) never exceeds
    max_position_notional - ported from the original's
    cap_primary_size_to_headroom.

    Only applies to non-reduce-only orders - reduce-only orders always
    shrink the position, so they can never breach this ceiling and
    must never be capped by it (capping a reduce-only order would work
    against closing a position, which is the opposite of the intent).
    This guard is also exactly why the two newly-added primary legs
    (Positive+Long's bid, Negative+Short's ask) get capped correctly
    here with no changes needed to this function or to main.py's
    existing calls into it - they're non-reduce-only, so they're
    already in scope.

    current_position_notional is signed - positive means long, negative
    means short. Headroom for a buy shrinks as the long position grows
    (or grows as a short position shrinks); mirrored for a sell."""
    if order is None or order.reduce_only:
        return order

    if order.is_buy:
        remaining_notional = max_position_notional - current_position_notional
    else:
        remaining_notional = max_position_notional + current_position_notional

    if remaining_notional <= 0:
        return None  # no headroom left at all

    remaining_size = remaining_notional / order.price
    if order.size <= remaining_size:
        return order  # fits within headroom as-is - return the SAME object,
                       # so callers can tell nothing was actually capped
    capped_size = remaining_size
    if lot_size > 0:
        capped_size = (capped_size // lot_size) * lot_size  # floor to a valid lot, never round up past headroom
    if capped_size <= 0:
        return None
    # The headroom cap can shrink an otherwise-valid entry below the
    # venue's minimum notional.  Do not submit that remainder: rounding
    # it up would breach the configured position ceiling.
    if order.price * capped_size < config.MIN_NOTIONAL_USD:
        return None
    return Order(order.is_buy, order.price, capped_size, order.reduce_only)


def should_requote(current_price: float, current_size: float, new_order: Order) -> bool:
    """True if the difference is big enough to bother cancelling and
    replacing a resting order - avoids churn over trivial changes."""
    price_diff_bps = abs(new_order.price - current_price) / current_price * 10_000.0
    if price_diff_bps >= config.REQUOTE_PRICE_BUFFER_BPS:
        return True
    if current_size <= 0:
        return True
    size_diff_pct = abs(new_order.size - current_size) / current_size * 100.0
    return size_diff_pct >= config.REQUOTE_SIZE_BUFFER_PCT


def side_needs_requote(current_price, current_size, order: Optional[Order]) -> bool:
    """Same idea as should_requote, but also covers the two edge cases
    that matter for bulk orders specifically: nothing resting but
    something wanted, or something resting but nothing wanted anymore.
    should_requote alone can't answer those since it assumes both a
    real current price and a real new order."""
    if order is None:
        return current_price is not None
    if current_price is None:
        return True
    return should_requote(current_price, current_size, order)
