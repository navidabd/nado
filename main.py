"""
Nado version of the live trading loop - same strategy, same decision
logic, same MarketState mechanics as the Decibel version, only the
execution layer (nado_client.py) and market data source (nado_ws.py)
are different. Starting with PUMP only, per request.

WHAT'S IDENTICAL TO THE DECIBEL VERSION (ported directly, not rewritten):
  - MarketState's position/entry-price tracking (projected_position,
    apply_fill, refresh_position_and_equity, pending_entry_size) - this
    is pure state management with zero Decibel-specific calls in it,
    so it's copied unchanged.
  - The whole strategy.decide() / taker.decide_taker() call pattern,
    the whisper application, the notional ceiling check, the per-cycle
    log line - all identical in shape to the Decibel version.

WHAT'S DIFFERENT, AND WHY:
  - No bulk/single distinction. Decibel had one atomic transaction that
    replaced both sides at once ("bulk"); no equivalent was confirmed
    for Nado (see nado_client.py's docstring), so both sides are
    managed independently here via cancel+place, same pattern Decibel's
    OWN reduce-only path already used successfully - not a downgrade,
    an extension of an already-proven pattern to all quoting.
  - No account-wide sequence number to manage. Nado's nonce
    (gen_order_nonce()) is self-contained per order - there's no
    Aptos-style shared, strictly-ordered counter to worry about, so an
    entire class of concurrency concerns from the Decibel version
    (the _bulk_sequence race, the _cached_sequence_lock) simply doesn't
    exist here.
  - Position + equity come from ONE call (get_subaccount_info) instead
    of two - Nado's own response already bundles both, so there's no
    redundancy to fix here the way there was for Decibel.

STILL UNVERIFIED - see nado_client.py's docstring for the full list.
Run check_nado_setup.py BEFORE trusting this with real orders.
"""

import logging
import logging.handlers
import signal
import sys
import threading
import time

import config
import nado_client as client
import strategy
import taker
from binance_ws import BinanceListener
from binance_whisper import BinanceWhisper
from fair_value import EmaFairValue
from kill_switch import KillSwitch
from nado_ws import NadoListener

logger = logging.getLogger("nado_strategy")
logger.setLevel(logging.DEBUG)

_file_handler = logging.handlers.TimedRotatingFileHandler(
    "trading.log", when="midnight", backupCount=config.LOG_RETENTION_DAYS, encoding="utf-8", utc=False,
)
_file_handler.setLevel(logging.DEBUG)
_file_handler.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(message)s", datefmt="%m-%d %H:%M:%S"))

_console_handler = logging.StreamHandler(sys.stdout)
_console_handler.setLevel(logging.INFO)
_console_handler.setFormatter(logging.Formatter("%(message)s"))

logger.addHandler(_file_handler)
logger.addHandler(_console_handler)
logger.propagate = False

class Resting:
    """Identical role to the Decibel version - tracks what we currently
    believe is resting on one side. `digest` replaces `cloid` (Nado's
    own order identifier, returned by place_order)."""
    def __init__(self):
        self.price = None
        self.size = None
        self.digest = None
        self.uncertain = False

    def is_active(self):
        return self.digest is not None


class MarketState:
    def __init__(self, name: str, product_id: int, product_info: dict):
        self.name = name
        self.product_id = product_id
        self.product_info = product_info

        # CONFIRMED convention (stated directly in Nado's docs): ALL
        # order amounts/prices are x18 fixed-point regardless of the
        # asset's own decimals - so unlike Decibel, there's no
        # per-market decimals math needed to get "human" units, the
        # x18->float conversion is uniform everywhere. size_increment/
        # price_increment_x18 are ASSUMED to already be human-unit x18
        # values (not raw on-chain integers) - matches the docs' own
        # stated blanket convention, not independently re-derived.
        X18 = 10 ** 18
        self.price_increment_x18 = int(product_info["price_increment_x18"])
        self.size_increment_x18 = int(product_info["size_increment"])
        self.tick_size_human = self.price_increment_x18 / X18
        self.lot_size_human = self.size_increment_x18 / X18
        # ASSUMED: min_size is documented as "in quote currency
        # (USDT0)" for Nado - i.e. a dollar/notional minimum, NOT a
        # base-asset-unit minimum like Decibel's min_size was. Treated
        # as a notional floor below - flagged clearly since getting
        # this backwards would silently let orders through that should
        # have been rejected, or reject ones that should pass.
        # Deliberately NOT derived from product_info["min_size"] - that
        # field's real formula turned out to be more subtle than
        # "notional must clear this value" (a real $9.64 trade
        # succeeded through Nado's own UI despite this market's
        # min_size implying $100 was required) - so this uses an
        # explicit, known-safe constant instead of an API value we
        # don't fully understand yet. See config.MIN_NOTIONAL_USD.
        self.min_notional_usd = config.MIN_NOTIONAL_USD
        self.price_decimals = 6  # display only; Nado has no per-market decimals concept to read this from

        self.fair_value = EmaFairValue(config.EMA_TERMS)
        self.binance_whisper = BinanceWhisper(
            config.BINANCE_WHISPER_FAST_HALFLIFE_SEC, config.BINANCE_WHISPER_SLOW_HALFLIFE_SEC)
        self.binance_symbol = config.BINANCE_SYMBOLS.get(name)
        self.last_bias = "Neutral"
        self.bid_resting = Resting()
        self.ask_resting = Resting()
        self.position = {"size": 0.0, "entry_price": None}
        self.local_position_delta = 0.0
        self.local_entry_price = None
        self.stop_loss_entry_price = None
        self.stop_loss_side = 0
        self.last_position_poll = 0.0
        self.position_refresh_version = 0
        self.required_position_refresh_version = 0
        self.equity = None
        self.leverage = config.MARKET_LEVERAGE.get(name, config.DEFAULT_LEVERAGE)
        self.max_notional_usd = config.MARKET_MAX_NOTIONAL_USD[name]
        self.taker_min_notional_usd = config.TAKER_MIN_NOTIONAL_USD
        self.taker_max_notional_usd = config.MARKET_TAKER_MAX_NOTIONAL_USD[name]
        self.kill_switch = KillSwitch()
        self.last_taker_fire_time = 0.0
        self.last_debug_log_time = 0.0
        self.last_logged_edge_regime = None
        self._position_lock = threading.Lock()

    # --- Identical to the Decibel version - pure state management, no
    # venue-specific calls, so copied unchanged. ---

    def projected_position(self) -> float:
        with self._position_lock:
            return self.position["size"] + self.local_position_delta

    def projected_entry_price(self):
        with self._position_lock:
            return self.local_entry_price if self.local_entry_price is not None else self.position["entry_price"]

    def apply_fill(self, signed_delta: float, fill_price: float):
        with self._position_lock:
            old_position = self.position["size"] + self.local_position_delta
            old_entry = self.local_entry_price if self.local_entry_price is not None else self.position["entry_price"]
            new_position = old_position + signed_delta
            size = abs(signed_delta)

            if abs(new_position) < 1e-9:
                self.local_entry_price = None
            else:
                new_side = 1 if new_position > 0 else -1
                if old_position == 0 or (old_position > 0) != (new_position > 0):
                    self.local_entry_price = fill_price
                elif abs(new_position) > abs(old_position):
                    old_abs = abs(old_position)
                    base_entry = old_entry if old_entry is not None else fill_price
                    self.local_entry_price = (old_abs * base_entry + size * fill_price) / (old_abs + size)

                if self.stop_loss_entry_price is None:
                    self.stop_loss_entry_price = fill_price
                    self.stop_loss_side = new_side

            self.local_position_delta += signed_delta

    def stop_loss_snapshot(self):
        with self._position_lock:
            return (
                self.position["size"] + self.local_position_delta,
                self.stop_loss_entry_price,
                self.stop_loss_side,
            )

    def set_verified_flat(self):
        with self._position_lock:
            self.position = {"size": 0.0, "entry_price": None}
            self.local_position_delta = 0.0
            self.local_entry_price = None
            self.stop_loss_entry_price = None
            self.stop_loss_side = 0

    def refresh_position_and_equity(self, position, equity):
        with self._position_lock:
            resumed = False
            if position is not None:
                self.position = position
                self.local_position_delta = 0.0
                self.local_entry_price = None
                if abs(position["size"]) < 1e-9:
                    self.stop_loss_entry_price = None
                    self.stop_loss_side = 0
                was_waiting = self.position_refresh_version < self.required_position_refresh_version
                self.position_refresh_version += 1
                resumed = was_waiting and self.position_refresh_version >= self.required_position_refresh_version
            if equity is not None:
                self.equity = equity
            return resumed

    def require_position_refresh(self):
        with self._position_lock:
            self.required_position_refresh_version = max(
                self.required_position_refresh_version,
                self.position_refresh_version + 1,
            )

    def position_refresh_ready(self) -> bool:
        with self._position_lock:
            return self.position_refresh_version >= self.required_position_refresh_version

    def pending_entry_size(self) -> float:
        position = self.projected_position()
        pending = 0.0
        if position > 1e-9 and self.bid_resting.is_active():
            pending += self.bid_resting.size or 0.0
        elif position < -1e-9 and self.ask_resting.is_active():
            pending += self.ask_resting.size or 0.0
        return pending


_shutdown_requested = False
_shutdown_reason = None
_rate_limit_until = 0.0
_rate_limit_lock = threading.Lock()
_stop_loss_active = False
_stop_loss_cooldown_until = 0.0


def _is_rate_limit_error(error) -> bool:
    text = str(error).lower()
    return "too many requests" in text or "rate limit" in text or "status code 429" in text


def _is_reduce_only_position_error(error) -> bool:
    text = str(error).lower()
    return '"error_code":2064' in text or "reduce only order increases position" in text


def _is_cancel_and_place_fill_guard_error(error) -> bool:
    text = str(error).lower()
    return ("execute_cancel_and_place" in text
            and ("2120" in text or "2121" in text))


def _is_post_only_cross_error(error) -> bool:
    text = str(error).lower().replace("_", "-")
    return "post-only" in text and ("cross" in text or "take liquidity" in text)


def _pause_for_rate_limit(error):
    global _rate_limit_until
    with _rate_limit_lock:
        _rate_limit_until = max(
            _rate_limit_until,
            time.monotonic() + config.RATE_LIMIT_PAUSE_SEC,
        )
    logger.warning(
        f"Nado rate limit reached - pausing all order actions for "
        f"{config.RATE_LIMIT_PAUSE_SEC:.1f}s: {error}"
    )


def _rate_limit_remaining() -> float:
    with _rate_limit_lock:
        return max(0.0, _rate_limit_until - time.monotonic())


def _wait_for_rate_limit_pause():
    while True:
        remaining = _rate_limit_remaining()
        if remaining <= 0:
            return
        time.sleep(remaining)


def _request_shutdown(reason: str):
    global _shutdown_requested, _shutdown_reason
    if not _shutdown_requested:
        _shutdown_reason = reason
        logger.warning(f"Emergency shutdown requested: {reason}")
    _shutdown_requested = True


def _submission_blocked(m: MarketState) -> bool:
    return (_shutdown_requested or _stop_loss_active or m.kill_switch.is_latched
            or not m.position_refresh_ready() or _rate_limit_remaining() > 0)


def _handle_sigint(signum, frame):
    _request_shutdown("Ctrl+C")


def cancel_if_resting(m: MarketState, resting: Resting, label: str):
    if not resting.is_active():
        return
    try:
        client.cancel_order(m.product_id, resting.digest)
        logger.info(f"  [{m.name}] cancelled resting {label} (digest={resting.digest})")
    except Exception as e:
        if _is_rate_limit_error(e):
            _pause_for_rate_limit(e)
        logger.warning(f"  [{m.name}] cancel {label} FAILED: {e} - treating as uncertain")
        resting.uncertain = True
        return
    resting.price = None
    resting.size = None
    resting.digest = None
    resting.uncertain = False


def apply_side(m: MarketState, resting: Resting, order, label: str):
    """Replaces what's resting on one side with the given order, or
    clears it if order is None. Uses Nado's real atomic cancel_and_place
    when something valid is already resting (one request, replaces the
    manual cancel-then-place two-step); falls back to a plain
    place_order for the first placement on a side, or after a previous
    cancel/replace left this side's state uncertain (a stale digest
    isn't safe to hand to cancel_and_place, since we can't be sure it
    still refers to a live order)."""
    if _submission_blocked(m):
        return

    if order is None:
        cancel_if_resting(m, resting, label)
        return

    if resting.is_active() and not resting.uncertain and not strategy.should_requote(resting.price, resting.size, order):
        return  # close enough to what's already resting, leave it alone

    try:
        if resting.is_active() and not resting.uncertain:
            result = client.cancel_and_place(
                m.product_id, resting.digest, order.price, order.size, order.is_buy,
                price_increment_x18=m.price_increment_x18, size_increment_x18=m.size_increment_x18,
                reduce_only=order.reduce_only,
            )
            action_label = "replacing"
        else:
            if resting.is_active():
                cancel_if_resting(m, resting, label)  # clear a stale/uncertain digest first
                if resting.is_active() or _submission_blocked(m):
                    return
                # Do not replace immediately after reconciling an uncertain
                # order. Wait for an authoritative position refresh first.
                m.require_position_refresh()
                return
            result = client.place_order(
                m.product_id, order.price, order.size, order.is_buy,
                price_increment_x18=m.price_increment_x18, size_increment_x18=m.size_increment_x18,
                reduce_only=order.reduce_only,
            )
            action_label = "placing"
        digest = result.data.digest if hasattr(result, "data") else result["data"]["digest"]
        resting.price = order.price
        resting.size = order.size
        resting.digest = digest
        resting.uncertain = False
        logger.info(f"  [{m.name}] {action_label} {label}: {'BUY' if order.is_buy else 'SELL'} "
                    f"{order.size:.6f} @ {order.price:.{m.price_decimals}f} reduce_only={order.reduce_only} "
                    f"digest={digest}")
    except Exception as e:
        if _is_rate_limit_error(e):
            _pause_for_rate_limit(e)
            return
        if _is_cancel_and_place_fill_guard_error(e):
            resting.uncertain = True
            m.require_position_refresh()
            logger.info(
                f"  [{m.name}] {label} replacement aborted because the old order "
                "filled or could not be cancelled - waiting for a position refresh"
            )
            return
        if _is_post_only_cross_error(e):
            if resting.is_active():
                resting.uncertain = True
                m.require_position_refresh()
            logger.info(f"  [{m.name}] {label} post-only quote would cross - skipped")
            return
        if order.reduce_only and _is_reduce_only_position_error(e):
            resting.uncertain = True
            m.require_position_refresh()
            logger.warning(
                f"  [{m.name}] {label} reduce-only rejected because it would increase the position - "
                "waiting for the next inventory refresh"
            )
            return
        logger.warning(f"  [{m.name}] {label} apply FAILED: {e} - treating as uncertain")
        resting.uncertain = True
        m.kill_switch.report_action_failure(time.time(), detail=f"{label} apply: {e}")


def maker_order_for_current_mode(order):
    """Keep reduce-only maker exits active in taker-only entry mode."""
    if order is None or config.MAKER_ENTRY_ENABLED or order.reduce_only:
        return order
    return None


def process_new_fills(listener: NadoListener, markets_by_product: dict):
    for f in listener.get_new_fills():
        pid = f.get("product_id")
        m = markets_by_product.get(pid)
        if m is None:
            continue
        signed_delta = f["size"] if f["is_bid"] else -f["size"]
        logger.info(f"FILL: {'BUY' if f['is_bid'] else 'SELL'} {f['size']} @ {f['price']} "
                    f"product={pid} fee={f['fee']} taker={f['is_taker']}")
        _, previous_stop_entry, previous_stop_side = m.stop_loss_snapshot()
        m.apply_fill(signed_delta, f["price"])
        position, stop_entry, stop_side = m.stop_loss_snapshot()
        if stop_entry is not None and (
                previous_stop_entry is None or previous_stop_side != stop_side):
            direction = "LONG" if stop_side > 0 else "SHORT"
            distance = config.STOP_LOSS_BPS / 10_000.0
            stop_price = stop_entry * (1.0 - distance if stop_side > 0 else 1.0 + distance)
            logger.warning(
                f"[{m.name}] fixed {direction} stop armed from first fill: "
                f"entry={stop_entry:.{m.price_decimals}f} "
                f"stop={stop_price:.{m.price_decimals}f} position={position:.6f}"
            )


def _triggered_stop_loss(markets: list, listener: NadoListener):
    for m in markets:
        position, entry_price, entry_side = m.stop_loss_snapshot()
        if entry_price is None or abs(position) < 1e-9:
            continue

        current_side = 1 if position > 0 else -1
        if current_side != entry_side:
            continue

        depth = listener.get_best_bid_ask(m.product_id)
        if depth is None:
            continue
        best_bid, best_ask = depth

        distance = config.STOP_LOSS_BPS / 10_000.0
        if current_side > 0:
            stop_price = entry_price * (1.0 - distance)
            exit_price = best_bid
            triggered = exit_price <= stop_price
        else:
            stop_price = entry_price * (1.0 + distance)
            exit_price = best_ask
            triggered = exit_price >= stop_price

        if triggered:
            return m, position, entry_price, stop_price, exit_price
    return None


def maybe_fire_taker(m: MarketState, fair_bid: float, fair_ask: float, best_bid: float, best_ask: float,
                      listener: NadoListener, projected_position: float):
    if not config.TAKER_ENABLED or _submission_blocked(m):
        return
    now = time.time()
    if now - m.last_taker_fire_time < config.TAKER_COOLDOWN_SEC:
        return

    bid_depth, ask_depth = listener.get_depth(m.product_id)
    if not bid_depth and not ask_depth:
        return

    order, taker_edge_bps, taker_edge_fraction = taker.decide_taker(
        fair_bid=fair_bid, fair_ask=fair_ask, best_bid=best_bid, best_ask=best_ask,
        bid_depth=bid_depth, ask_depth=ask_depth,
        projected_position=projected_position,
        max_position_notional=m.max_notional_usd,
        max_taker_notional=m.taker_max_notional_usd,
        tick_size=m.tick_size_human, lot_size=m.lot_size_human,
        min_notional_usd=m.taker_min_notional_usd,
    )
    if order is None:
        return

    m.last_taker_fire_time = now
    if _submission_blocked(m):
        return
    try:
        result = client.place_ioc_order(
            m.product_id, order.price, order.size, order.is_buy,
            price_increment_x18=m.price_increment_x18, size_increment_x18=m.size_increment_x18,
        )
        digest = result.data.digest if hasattr(result, "data") else result["data"]["digest"]
        logger.info(f"[{m.name}] taker firing: {'BUY' if order.is_buy else 'SELL'} "
                    f"{order.size:.6f} @ {order.price:.{m.price_decimals}f} (IOC) "
                    f"edge_bps={taker_edge_bps:.2f} edge_fraction={taker_edge_fraction:.2f} digest={digest}")
    except Exception as e:
        if _is_rate_limit_error(e):
            _pause_for_rate_limit(e)
            return
        logger.warning(f"[{m.name}] taker order FAILED: {e}")
        m.kill_switch.report_action_failure(time.time(), detail=f"taker: {e}")


def _position_poll_loop(markets: list, stop_event: threading.Event):
    """Simplified vs. the Decibel version: Nado's get_subaccount_info
    returns EVERY position and the account's balance/health in one
    call, so there's no N-calls-per-round redundancy to fix here the
    way there was for Decibel (get_all_positions/get_account_equity) -
    it's already exactly one call per round, covering everything,
    regardless of how many markets are configured."""
    while not stop_event.is_set():
        now = time.time()
        due = [m for m in markets if now - m.last_position_poll >= config.POSITION_POLL_INTERVAL_SEC]
        if not due:
            stop_event.wait(0.2)
            continue
        for m in due:
            m.last_position_poll = now

        info = None
        try:
            info = client.get_subaccount_info()
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            logger.warning(f"subaccount info fetch failed: {e} - using last known for all markets this round")

        equity = None
        if info is not None:
            try:
                # ASSUMED equity proxy - unweighted health's (assets -
                # liabilities). Not independently confirmed as the
                # right "equity" number to log/display; margin isn't
                # auto-enforced regardless (see config.py), so this is
                # informational only, not gating any decision.
                unweighted = info.healths[2] if hasattr(info, "healths") else info["healths"][2]
                assets = float(unweighted.assets if hasattr(unweighted, "assets") else unweighted["assets"]) / 1e18
                liabilities = float(unweighted.liabilities if hasattr(unweighted, "liabilities") else unweighted["liabilities"]) / 1e18
                equity = assets - liabilities
                logger.debug(f"[equity] {equity:.2f} (account-wide, unweighted health - see main.py's ASSUMED note)")
            except Exception as e:
                logger.warning(f"could not parse equity from subaccount info: {e}")

        for m in due:
            position = None
            if info is not None:
                try:
                    perp_balances = info.perp_balances if hasattr(info, "perp_balances") else info["perp_balances"]
                    match = next((b for b in perp_balances
                                  if (b.product_id if hasattr(b, "product_id") else b["product_id"]) == m.product_id), None)
                    if match is None:
                        position = {"size": 0.0, "entry_price": None}
                    else:
                        amount = match.balance.amount if hasattr(match, "balance") else match["balance"]["amount"]
                        size = float(amount) / 1e18
                        # entry_price isn't directly given by this
                        # endpoint the way Decibel's was - left None
                        # (only affects markout_ratio, a refinement,
                        # not correctness - see strategy.py) until/
                        # unless a real entry-price field is confirmed
                        # for this response.
                        position = {"size": size, "entry_price": None}
                except Exception as e:
                    logger.warning(f"[{m.name}] could not parse position from subaccount info: {e}")
            if position is not None:
                logger.debug(f"[{m.name}] [position] size={position['size']}")
            resumed = m.refresh_position_and_equity(position, equity)
            if resumed:
                logger.info(f"[{m.name}] inventory refreshed - order actions resumed")


def run_one_cycle_submit(m: MarketState, listener: NadoListener, binance_listener: BinanceListener):
    if _submission_blocked(m):
        return None

    depth = listener.get_best_bid_ask(m.product_id)
    if depth is None:
        logger.warning(f"[{m.name}] Nado market data unavailable - cancelling quotes")
        cancel_if_resting(m, m.bid_resting, "bid")
        cancel_if_resting(m, m.ask_resting, "ask")
        return None
    best_bid, best_ask = depth

    now = time.time()
    m.fair_value.update(best_bid, best_ask, now)
    venue_price = (best_bid + best_ask) / 2.0

    whisper_value = 0.0
    if config.BINANCE_WHISPER_ENABLED:
        binance_depth = binance_listener.get_best_bid_ask(m.name)
        if binance_depth is not None:
            binance_best_bid, binance_best_ask = binance_depth
            whisper_value = m.binance_whisper.update(binance_best_bid, binance_best_ask, now)

    adjusted_fair_bid = m.fair_value.fair_bid + whisper_value
    adjusted_fair_ask = m.fair_value.fair_ask + whisper_value

    projected_position = m.projected_position()
    decision = strategy.decide(
        fair_bid=adjusted_fair_bid,
        fair_ask=adjusted_fair_ask,
        venue_price=venue_price,
        position=projected_position,
        entry_price=m.projected_entry_price(),
        max_notional_usd=m.max_notional_usd,
        last_bias=m.last_bias,
        lot_size=m.lot_size_human,
        min_size=m.min_notional_usd / venue_price,
        pending_entry_size=m.pending_entry_size(),
    )
    m.last_bias = decision.new_bias

    position_notional = projected_position * venue_price
    capped_bid = strategy.cap_entry_to_position_headroom(
        decision.bid, position_notional, m.max_notional_usd, lot_size=m.lot_size_human)
    capped_ask = strategy.cap_entry_to_position_headroom(
        decision.ask, position_notional, m.max_notional_usd, lot_size=m.lot_size_human)
    decision.bid = capped_bid
    decision.ask = capped_ask

    distance_ratio = (
        abs(decision.signed_edge_bps) / decision.entry_threshold_bps
        if decision.entry_threshold_bps > 0 else 0.0
    )

    now_for_log = time.time()
    regime_changed = m.last_logged_edge_regime != decision.edge_regime
    if regime_changed or (now_for_log - m.last_debug_log_time >= config.LOG_DEBUG_MIN_INTERVAL_SEC):
        m.last_debug_log_time = now_for_log
        m.last_logged_edge_regime = decision.edge_regime
        fair_mid_val = (m.fair_value.fair_bid + m.fair_value.fair_ask) / 2
        snapshot_line = (f"[{m.name}] edge_regime={decision.edge_regime} inventory_regime={decision.inventory_regime} "
                         f"fair_mid={fair_mid_val:.{m.price_decimals}f} whisper={whisper_value:+.{m.price_decimals}f} "
                         f"venue={venue_price:.{m.price_decimals}f} edge_bps={decision.signed_edge_bps:.2f} "
                         f"threshold_bps={decision.entry_threshold_bps:.2f} distance_ratio={distance_ratio:.2f}")
        logger.debug(snapshot_line)
        if decision.edge_regime != "Neutral":
            logger.info(snapshot_line)

    # Taker-only entry mode still keeps the strategy's resting
    # reduce-only take-profit orders. Only exposure-adding maker orders
    # are filtered out.
    decision.bid = maker_order_for_current_mode(decision.bid)
    decision.ask = maker_order_for_current_mode(decision.ask)
    apply_side(m, m.bid_resting, decision.bid, "bid")
    apply_side(m, m.ask_resting, decision.ask, "ask")

    maybe_fire_taker(m, adjusted_fair_bid, adjusted_fair_ask, best_bid, best_ask, listener, projected_position)
    return {"m": m}


def _clear_local_resting(m: MarketState):
    for resting in (m.bid_resting, m.ask_resting):
        resting.price = None
        resting.size = None
        resting.digest = None
        resting.uncertain = False


def _open_order_digests(orders) -> list:
    return [o.digest if hasattr(o, "digest") else o.get("digest") for o in orders]


def _cancelled_order_digests(result) -> list:
    data = result.data if hasattr(result, "data") else result.get("data")
    if data is None:
        return []
    orders = data.cancelled_orders if hasattr(data, "cancelled_orders") else data.get("cancelled_orders", [])
    return _open_order_digests(orders)


def _locally_tracked_order_digests(m: MarketState) -> list:
    return [
        resting.digest
        for resting in (m.bid_resting, m.ask_resting)
        if resting.is_active() and resting.digest
    ]


def _cancel_and_verify_all_orders(m: MarketState) -> bool:
    for attempt in range(1, config.SHUTDOWN_MAX_ATTEMPTS + 1):
        _wait_for_rate_limit_pause()
        tracked_digests = _locally_tracked_order_digests(m)
        try:
            result = client.cancel_all_orders(m.product_id)
            cancelled_digests = _cancelled_order_digests(result)
            logger.info(
                f"  [{m.name}] product cancel returned {len(cancelled_digests)} cancelled order(s): "
                f"{cancelled_digests}"
            )
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            else:
                logger.warning(f"[{m.name}] product cancel attempt {attempt} FAILED: {e}")
            time.sleep(config.SHUTDOWN_RETRY_SEC)
            continue

        missing_digests = [digest for digest in tracked_digests if digest not in cancelled_digests]
        for digest in missing_digests:
            _wait_for_rate_limit_pause()
            try:
                result = client.cancel_order(m.product_id, digest)
                direct_cancelled = _cancelled_order_digests(result)
                if digest in direct_cancelled:
                    logger.info(f"  [{m.name}] directly cancelled tracked order {digest}")
                else:
                    logger.warning(
                        f"[{m.name}] direct cancel response did not confirm tracked order {digest}"
                    )
            except Exception as e:
                if _is_rate_limit_error(e):
                    _pause_for_rate_limit(e)
                else:
                    logger.warning(f"[{m.name}] direct cancel of tracked order {digest} FAILED: {e}")

        time.sleep(config.SHUTDOWN_RETRY_SEC)
        consecutive_empty = 0
        for verification in range(1, 3):
            _wait_for_rate_limit_pause()
            try:
                orders = client.get_open_orders(m.product_id)
            except Exception as e:
                if _is_rate_limit_error(e):
                    _pause_for_rate_limit(e)
                else:
                    logger.warning(
                        f"[{m.name}] open-order verification {verification}/2 "
                        f"on attempt {attempt} FAILED: {e}"
                    )
                break

            if orders:
                logger.warning(
                    f"[{m.name}] {len(orders)} order(s) still open after cancel attempt {attempt}: "
                    f"{_open_order_digests(orders)}"
                )
                break

            consecutive_empty += 1
            logger.info(f"  [{m.name}] open-order verification {verification}/2: empty")
            if verification < 2:
                time.sleep(config.SHUTDOWN_RETRY_SEC)

        if consecutive_empty == 2:
            _clear_local_resting(m)
            logger.info(f"  [{m.name}] verified twice: no open orders")
            return True

        time.sleep(config.SHUTDOWN_RETRY_SEC)

    return False


def _close_and_verify_position(m: MarketState) -> bool:
    last_position = None
    for attempt in range(1, config.SHUTDOWN_MAX_ATTEMPTS + 1):
        _wait_for_rate_limit_pause()
        try:
            position = client.get_position_size(m.product_id)
            last_position = position
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            else:
                logger.warning(f"[{m.name}] position verification attempt {attempt} FAILED: {e}")
            time.sleep(config.SHUTDOWN_RETRY_SEC)
            continue

        if abs(position) < 1e-9:
            logger.info(f"  [{m.name}] verified: position is flat")
            return True

        try:
            market_price = client.get_market_price(m.product_id)
            bid_x18 = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price["bid_x18"]
            ask_x18 = market_price.ask_x18 if hasattr(market_price, "ask_x18") else market_price["ask_x18"]
            best_bid, best_ask = float(bid_x18) / 1e18, float(ask_x18) / 1e18
            is_buy = position < 0
            slippage = config.SHUTDOWN_CLOSE_SLIPPAGE_BPS / 10_000.0
            close_price = best_ask * (1.0 + slippage) if is_buy else best_bid * (1.0 - slippage)
            close_size = max(abs(position), (m.min_notional_usd * 2.0) / close_price)

            result = client.place_ioc_order(
                m.product_id, close_price, close_size, is_buy,
                price_increment_x18=m.price_increment_x18,
                size_increment_x18=m.size_increment_x18,
                reduce_only=True,
            )
            digest = result.data.digest if hasattr(result, "data") else result["data"]["digest"]
            logger.warning(
                f"[{m.name}] emergency reduce-only IOC: {'BUY' if is_buy else 'SELL'} "
                f"{close_size:.6f} @ {close_price:.{m.price_decimals}f} digest={digest}"
            )
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            elif _is_reduce_only_position_error(e):
                logger.info(f"[{m.name}] close order found no position on that side - verifying inventory again")
            else:
                logger.warning(f"[{m.name}] emergency close attempt {attempt} FAILED: {e}")

        time.sleep(config.SHUTDOWN_RETRY_SEC)

    logger.critical(f"[{m.name}] position could not be verified flat; last position={last_position}")
    return False


def _verified_emergency_cleanup(markets: list, reason: str = None) -> bool:
    logger.warning(f"Emergency cleanup started ({reason or _shutdown_reason or 'shutdown'})")
    cancelled = {}
    for m in markets:
        cancelled[m.product_id] = _cancel_and_verify_all_orders(m)

    positions_flat = True
    for m in markets:
        if not cancelled[m.product_id]:
            logger.critical(f"[{m.name}] will not submit a close while open orders remain unverified")
            positions_flat = False
            continue
        positions_flat = _close_and_verify_position(m) and positions_flat

    final_orders_clear = True
    for m in markets:
        final_orders_clear = _cancel_and_verify_all_orders(m) and final_orders_clear

    return positions_flat and final_orders_clear


def _start_stop_loss_cooldown(markets: list, trigger) -> bool:
    global _stop_loss_active, _stop_loss_cooldown_until

    m, position, entry_price, stop_price, exit_price = trigger
    _stop_loss_active = True
    logger.warning(
        f"[{m.name}] STOP LOSS triggered: position={position:.6f} "
        f"first_entry={entry_price:.{m.price_decimals}f} "
        f"stop={stop_price:.{m.price_decimals}f} "
        f"executable_exit={exit_price:.{m.price_decimals}f}"
    )

    if not _verified_emergency_cleanup(markets, reason=f"[{m.name}] stop loss"):
        _request_shutdown(f"[{m.name}] stop-loss cleanup could not be verified")
        return False

    for market in markets:
        market.set_verified_flat()

    _stop_loss_cooldown_until = time.monotonic() + config.STOP_LOSS_COOLDOWN_SEC
    logger.warning(
        f"Stop-loss cleanup verified; all trading paused for "
        f"{config.STOP_LOSS_COOLDOWN_SEC:.0f}s"
    )
    return True


def _finish_stop_loss_cooldown(markets: list, listener: NadoListener) -> bool:
    global _stop_loss_active, _stop_loss_cooldown_until

    while not _shutdown_requested:
        remaining = _stop_loss_cooldown_until - time.monotonic()
        if remaining <= 0:
            break
        listener.wait_for_update(min(1.0, remaining))

    if _shutdown_requested:
        return False

    pending_fills = listener.get_new_fills()
    for f in pending_fills:
        logger.info(
            f"FILL during stop-loss cleanup/cooldown: "
            f"{'BUY' if f['is_bid'] else 'SELL'} {f['size']} @ {f['price']} "
            f"product={f['product_id']} fee={f['fee']} taker={f['is_taker']}"
        )

    for m in markets:
        position = None
        for attempt in range(1, config.SHUTDOWN_MAX_ATTEMPTS + 1):
            _wait_for_rate_limit_pause()
            try:
                position = client.get_position_size(m.product_id)
                break
            except Exception as e:
                if _is_rate_limit_error(e):
                    _pause_for_rate_limit(e)
                else:
                    logger.warning(
                        f"[{m.name}] post-cooldown position refresh attempt {attempt} FAILED: {e}"
                    )
                time.sleep(config.SHUTDOWN_RETRY_SEC)

        if position is None or abs(position) >= 1e-9:
            logger.critical(
                f"[{m.name}] cannot resume after stop-loss cooldown: "
                f"position is {'unknown' if position is None else position}"
            )
            _request_shutdown(f"[{m.name}] post-stop-loss position was not verified flat")
            return False

        m.set_verified_flat()
        try:
            market_price = client.get_market_price(m.product_id)
            bid_x18 = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price["bid_x18"]
            ask_x18 = market_price.ask_x18 if hasattr(market_price, "ask_x18") else market_price["ask_x18"]
            listener.seed_from_rest(m.product_id, float(bid_x18) / 1e18, float(ask_x18) / 1e18)
        except Exception as e:
            logger.warning(f"[{m.name}] post-cooldown BBO refresh failed: {e}")

    _stop_loss_cooldown_until = 0.0
    _stop_loss_active = False
    logger.warning("Stop-loss cooldown complete; normal trading resumed")
    return True


def main():
    signal.signal(signal.SIGINT, _handle_sigint)

    if not config.MARKETS:
        logger.warning("config.MARKETS is empty - nothing to trade.")
        return

    missing_binance = [name for name in config.MARKETS if name not in config.BINANCE_SYMBOLS]
    if missing_binance:
        logger.info(f"No Binance symbol configured for: {', '.join(missing_binance)} - these will run on pure "
                     f"Nado fair value only (no whisper).")
    for check_dict, dict_name in [(config.MARKET_MAX_NOTIONAL_USD, "MARKET_MAX_NOTIONAL_USD"),
                                    (config.MARKET_TAKER_MAX_NOTIONAL_USD, "MARKET_TAKER_MAX_NOTIONAL_USD"),
                                    (config.MARKET_LEVERAGE, "MARKET_LEVERAGE")]:
        missing = [name for name in config.MARKETS if name not in check_dict]
        if missing:
            logger.warning(f"No {dict_name} configured for: {', '.join(missing)} - add it before trading this market.")
            return

    logger.info("Fetching product info for every configured market (one call covers all of them)...")
    all_products_resp = client.get_all_products()
    perp_products = all_products_resp.perp_products if hasattr(all_products_resp, "perp_products") else all_products_resp["perp_products"]
    by_product_id = {}
    for p in perp_products:
        pid = p.product_id if hasattr(p, "product_id") else p["product_id"]
        by_product_id[pid] = p

    markets = []
    for name, product_id in config.MARKETS.items():
        if product_id not in by_product_id:
            logger.warning(f"'{name}' (product_id {product_id}) was not found in Nado's product list - "
                            f"double check the ID in config.MARKETS.")
            return
        p = by_product_id[product_id]
        book_info = p.book_info if hasattr(p, "book_info") else p["book_info"]
        product_info = {
            "price_increment_x18": book_info.price_increment_x18 if hasattr(book_info, "price_increment_x18") else book_info["price_increment_x18"],
            "size_increment": book_info.size_increment if hasattr(book_info, "size_increment") else book_info["size_increment"],
            "min_size": book_info.min_size if hasattr(book_info, "min_size") else book_info["min_size"],
        }
        logger.info(f"  [{name}] tick={float(product_info['price_increment_x18'])/1e18} "
                    f"lot={float(product_info['size_increment'])/1e18} "
                    f"min_notional=${float(product_info['min_size'])/1e18}")
        markets.append(MarketState(name, product_id, product_info))

    logger.info(f"Trading {len(markets)} market(s): {', '.join(m.name for m in markets)}")
    for m in markets:
        logger.info(f"  [{m.name}] position_notional_ceiling=${m.max_notional_usd:.2f} "
                    f"taker_order_range=${m.taker_min_notional_usd:.2f}-${m.taker_max_notional_usd:.2f} "
                    f"leverage={m.leverage}x (margin not auto-enforced - see config.py)")
    logger.info(
        f"Maker entries {'ENABLED' if config.MAKER_ENTRY_ENABLED else 'DISABLED'}; "
        "reduce-only maker exits ENABLED"
    )
    if config.TAKER_ENABLED:
        logger.info(f"Taker ENABLED: required_edge={config.TAKER_REQUIRED_EDGE_BPS}bps "
                    f"full_size_edge={config.TAKER_FULL_SIZE_EDGE_BPS}bps")

    if not config.MAKER_ENTRY_ENABLED:
        # IOC taker orders cannot rest. Start taker-only mode only after
        # confirming no quotes from an earlier maker run remain open.
        for m in markets:
            try:
                open_orders = client.get_open_orders(m.product_id)
            except Exception as e:
                logger.critical(
                    f"[{m.name}] cannot verify maker orders are clear before taker-only startup: {e}"
                )
                return
            if open_orders:
                logger.warning(
                    f"[{m.name}] found {len(open_orders)} open order(s) from an earlier run; cancelling them"
                )
                if not _cancel_and_verify_all_orders(m):
                    logger.critical(f"[{m.name}] could not verify all maker orders cancelled; refusing to trade")
                    return

    subaccount_hex = client.get_subaccount_hex()
    update_event = threading.Event()

    listener = NadoListener([m.product_id for m in markets], subaccount_hex=subaccount_hex, update_event=update_event)
    listener.start()

    logger.info("Seeding initial price for every market via REST (best_bid_offer only fires on an "
                "actual change, so a quiet book could otherwise leave us waiting indefinitely)...")
    for m in markets:
        try:
            market_price = client.get_market_price(m.product_id)
            bid_x18 = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price["bid_x18"]
            ask_x18 = market_price.ask_x18 if hasattr(market_price, "ask_x18") else market_price["ask_x18"]
            bid, ask = float(bid_x18) / 1e18, float(ask_x18) / 1e18
            listener.seed_from_rest(m.product_id, bid, ask)
            logger.info(f"  [{m.name}] seeded bid={bid:.{m.price_decimals}f} ask={ask:.{m.price_decimals}f}")
        except Exception as e:
            logger.warning(f"  [{m.name}] could not seed initial price via REST: {e} - "
                            f"will wait for the first WebSocket update instead")

    binance_listener = BinanceListener({m.name: m.binance_symbol for m in markets if m.binance_symbol},
                                        update_event=update_event)
    binance_listener.start()

    stop_event = threading.Event()
    poll_thread = threading.Thread(target=_position_poll_loop, args=(markets, stop_event), daemon=True)
    poll_thread.start()

    markets_by_product = {m.product_id: m for m in markets}

    logger.info("Waiting for initial market data...")
    time.sleep(3.0)

    try:
        while not _shutdown_requested:
            remaining = _rate_limit_remaining()
            if remaining > 0:
                time.sleep(remaining)
                continue

            process_new_fills(listener, markets_by_product)
            stop_loss_trigger = _triggered_stop_loss(markets, listener)
            if stop_loss_trigger is not None:
                if not _start_stop_loss_cooldown(markets, stop_loss_trigger):
                    break
                if not _finish_stop_loss_cooldown(markets, listener):
                    break
                continue

            for m in markets:
                if m.kill_switch.is_latched:
                    _request_shutdown(f"[{m.name}] kill switch: {m.kill_switch.latch_reason}")
                    break
                try:
                    run_one_cycle_submit(m, listener, binance_listener)
                except Exception as e:
                    logger.warning(f"[{m.name}] cycle error: {e}")
                    m.kill_switch.report_action_failure(time.time(), detail=f"cycle error: {e}")
                if m.kill_switch.is_latched:
                    _request_shutdown(f"[{m.name}] kill switch: {m.kill_switch.latch_reason}")
                    break
            if _shutdown_requested:
                break
            listener.wait_for_update(config.POLL_INTERVAL_SEC)
    finally:
        stop_event.set()
        poll_thread.join(timeout=2.0)
        if _verified_emergency_cleanup(markets):
            logger.info("Clean shutdown complete: all orders cancelled and all positions flat.")
        else:
            logger.critical("EMERGENCY SHUTDOWN INCOMPLETE - inspect remaining orders and positions immediately.")


if __name__ == "__main__":
    main()
