"""
D mode: retain the original taker entry signal, but manage one position
at a time using an initial 30-bps stop and 200-bps maker TP from first fill.
At +100 bps, the stop protects 20% of peak profit and never moves backward.
The legacy port description below describes the shared infrastructure;
the original strategy matrix is now used for signal logging, not exits.

Nado version of the live trading loop - same strategy, same decision
logic, same MarketState mechanics as the Decibel version, only the
execution layer (nado_client.py) and market data source (nado_ws.py)
are different. Starting with PUMP only, per request.

WHAT'S IDENTICAL TO THE DECIBEL VERSION (ported directly, not rewritten):
  - The projected-position interface and pending-entry guard. Inventory
    reconciliation now uses Nado account snapshots as the size authority,
    with a provisional first fill only before inventory has been observed.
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

import json
import logging
import math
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
from bbo_log import BboRecorder
from fair_value import EmaFairValue
from kill_switch import KillSwitch
from nado_ws import NadoListener
from phoenix_filter import PhoenixEntryFilter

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

bbo_recorder = BboRecorder(
    "nado_bbo_v2.csv", config.BBO_LOG_MAX_BYTES, config.BBO_LOG_BACKUP_COUNT,
    config.BBO_LOG_HEARTBEAT_SEC,
)
_bbo_log_error_last_time = 0.0

class Resting:
    """Identical role to the Decibel version - tracks what we currently
    believe is resting on one side. `digest` replaces `cloid` (Nado's
    own order identifier, returned by place_order)."""
    def __init__(self):
        self.price = None
        self.size = None
        self.digest = None
        self.uncertain = False
        self.expires_at = None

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
        self.phoenix_entry_filter = None
        self.last_phoenix_rejection = None
        self.last_phoenix_rejection_log_time = 0.0
        self.last_bias = "Neutral"
        self.bid_resting = Resting()
        self.ask_resting = Resting()
        self.position = {"size": 0.0, "entry_price": None}
        self.local_position_delta = 0.0
        self.local_entry_price = None
        self.stop_loss_entry_price = None
        self.stop_loss_side = 0
        self.stop_loss_peak_bps = 0.0
        self.stop_loss_trailing_active = False
        self.last_position_poll = 0.0
        self.position_refresh_version = 0
        # D must know startup inventory before it can open a position.
        self.required_position_refresh_version = 1
        self.equity = None
        self.leverage = config.MARKET_LEVERAGE.get(name, config.DEFAULT_LEVERAGE)
        self.max_notional_usd = config.MARKET_MAX_NOTIONAL_USD[name]
        self.taker_min_notional_usd = config.TAKER_MIN_NOTIONAL_USD
        self.taker_max_notional_usd = config.MARKET_TAKER_MAX_NOTIONAL_USD[name]
        self.kill_switch = KillSwitch()
        self.last_taker_fire_time = 0.0
        # IOC orders expire after 10 seconds. Until a successful REST
        # refresh after that deadline confirms flat, do not risk a
        # second entry while the first fill may still be in flight.
        self.entry_pending_until = None
        self.entry_pending_side = 0
        self.entry_anchor_retry_at = None
        self.entry_order_digest = None
        self.entry_order_side = 0
        self.entry_position_seen = False
        self.entry_recovery_attempted = False
        self.position_snapshot_barrier = 0.0
        self.last_position_refresh_time = 0.0
        self.last_debug_log_time = 0.0
        self.last_logged_edge_regime = None
        self.last_cooldown_signal_side = None
        self._position_lock = threading.Lock()

    # Account snapshots replace inventory. A first fill may provisionally
    # establish it before any non-flat snapshot, but is NEVER added to a
    # snapshot already reporting the entry. Later/exit fills are not deltas.

    def projected_position(self) -> float:
        with self._position_lock:
            return self.position["size"] + self.local_position_delta

    def projected_entry_price(self):
        with self._position_lock:
            return self.local_entry_price if self.local_entry_price is not None else self.position["entry_price"]

    def apply_fill(self, signed_delta: float, fill_price: float,
                   order_digest=None, first_fill=False):
        """Record our current entry's first fill, never add it to a snapshot.

        Other orders, duplicate/later partial fills and delayed exits cannot
        arm a new trade. Before inventory is observed, the confirmed first
        fill provisions its size so protection doesn't wait for REST. The
        next causally fresh snapshot replaces it, including a verified close.
        """
        with self._position_lock:
            side = 1 if signed_delta > 0 else -1
            position = self.position["size"]
            if (not first_fill or not order_digest
                    or order_digest != self.entry_order_digest
                    or side != self.entry_order_side or signed_delta == 0
                    or not math.isfinite(fill_price) or fill_price <= 0
                    or self.stop_loss_entry_price is not None
                    or (abs(position) >= 1e-9 and side != (1 if position > 0 else -1))):
                return False
            if abs(position) < 1e-9 and not self.entry_position_seen:
                self.local_position_delta = signed_delta
                self.entry_position_seen = True
            self.local_entry_price = fill_price
            self.stop_loss_entry_price = fill_price
            self.stop_loss_side = side
            self.stop_loss_peak_bps = 0.0
            self.stop_loss_trailing_active = False
            self.entry_pending_side = 0
            self.entry_anchor_retry_at = None
            # A REST request already in flight cannot erase this new anchor.
            self.position_snapshot_barrier = time.monotonic()
            return True

    def _clear_entry_tracking_locked(self):
        self.local_entry_price = None
        self.stop_loss_entry_price = None
        self.stop_loss_side = 0
        self.stop_loss_peak_bps = 0.0
        self.stop_loss_trailing_active = False
        self.entry_order_digest = None
        self.entry_order_side = 0
        self.entry_position_seen = False
        self.entry_recovery_attempted = False
        self.entry_pending_side = 0
        self.entry_anchor_retry_at = None

    def take_entry_recovery_request(self):
        """Claim at most one history lookup after the original 3s deadline."""
        with self._position_lock:
            position = self.position["size"]
            if (self.entry_anchor_retry_at is None
                    or time.monotonic() < self.entry_anchor_retry_at
                    or self.entry_recovery_attempted or not self.entry_order_digest
                    or self.stop_loss_entry_price is not None
                    or abs(position) < 1e-9
                    or self.entry_order_side != (1 if position > 0 else -1)):
                return None
            self.entry_recovery_attempted = True
            return self.entry_order_digest, self.entry_order_side

    def stop_loss_snapshot(self):
        with self._position_lock:
            return (
                self.position["size"] + self.local_position_delta,
                self.stop_loss_entry_price,
                self.stop_loss_side,
            )

    def update_protective_stop(self, exit_price, expected_side=None):
        """Update first-fill profit high-water mark using executable bid/ask.

        The lock keeps the peak with its position across fills and REST polls.
        Return None if inventory became flat or its anchor is not valid.
        """
        with self._position_lock:
            position = self.position["size"] + self.local_position_delta
            entry = self.stop_loss_entry_price
            side = self.stop_loss_side
            if (abs(position) < 1e-9 or entry is None or entry <= 0
                    or side != (1 if position > 0 else -1)
                    or (expected_side is not None and side != expected_side)):
                return None
            profit_bps = side * (exit_price / entry - 1.0) * 10_000.0
            previous_peak = self.stop_loss_peak_bps
            was_active = self.stop_loss_trailing_active
            self.stop_loss_peak_bps = max(previous_peak, profit_bps)
            if self.stop_loss_peak_bps + 1e-9 >= config.TRAILING_ACTIVATION_BPS:
                self.stop_loss_trailing_active = True
            stop_bps = -config.STOP_LOSS_BPS
            if self.stop_loss_trailing_active:
                stop_bps = max(stop_bps,
                               self.stop_loss_peak_bps * config.TRAILING_PROFIT_LOCK_RATIO)
            stop_price = entry * (1.0 + side * stop_bps / 10_000.0)
            raised = self.stop_loss_trailing_active and (
                not was_active or self.stop_loss_peak_bps > previous_peak)
            return (position, entry, side, stop_price, self.stop_loss_peak_bps,
                    self.stop_loss_trailing_active, raised)

    def entry_pending(self) -> bool:
        with self._position_lock:
            if self.entry_pending_until is None:
                return False
            if (abs(self.position["size"] + self.local_position_delta) < 1e-9
                    and self.last_position_refresh_time >= self.entry_pending_until):
                self.entry_pending_until = None
                self._clear_entry_tracking_locked()
                return False
            return True

    def defer_missing_entry_anchor(self):
        """One local three-second wait for our own recent entry's first fill.

        No REST calls/retries here. Existing fill processing and polling
        continue; repeated checks cannot extend the original deadline.
        Already-armed, invalid or opposite-side stops never receive grace.
        """
        with self._position_lock:
            position = self.position["size"] + self.local_position_delta
            if (abs(position) < 1e-9 or self.stop_loss_entry_price is not None
                    or self.stop_loss_side != 0
                    or self.entry_pending_side != (1 if position > 0 else -1)):
                return None
            now = time.monotonic()
            started = self.entry_anchor_retry_at is None
            if started:
                if self.entry_pending_until is None or now > self.entry_pending_until:
                    return None
                self.entry_anchor_retry_at = now + 3.0
            if now < self.entry_anchor_retry_at:
                return self.entry_anchor_retry_at, started
            return None

    def set_verified_flat(self):
        with self._position_lock:
            self.position = {"size": 0.0, "entry_price": None}
            self.local_position_delta = 0.0
            self.entry_pending_until = None
            self._clear_entry_tracking_locked()
            self.position_snapshot_barrier = time.monotonic()

    def refresh_position_and_equity(self, position, equity, refresh_started_at=None):
        with self._position_lock:
            resumed = False
            started = time.monotonic() if refresh_started_at is None else refresh_started_at
            if (position is not None
                    and started >= max(self.position_snapshot_barrier,
                                       self.last_position_refresh_time)):
                self.position = position
                self.local_position_delta = 0.0
                if abs(position["size"]) < 1e-9:
                    if (self.entry_position_seen or self.entry_pending_until is None
                            or started >= self.entry_pending_until):
                        self._clear_entry_tracking_locked()
                else:
                    self.entry_position_seen = True
                was_waiting = self.position_refresh_version < self.required_position_refresh_version
                self.position_refresh_version += 1
                self.last_position_refresh_time = started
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


def _is_ioc_no_cross_rejection(error) -> bool:
    """Only a definitive place-order rejection is safe to skip.

    The SDK raises the raw JSON response as ExecuteFailedException text.
    Do not classify timeouts, malformed responses or a mere mention of
    2056 as proof that an order was rejected without execution.
    """
    try:
        response = json.loads(str(error))
    except (ValueError, TypeError):
        return False
    return (isinstance(response, dict)
            and response.get("status") == "failure"
            and response.get("request_type") == "execute_place_order"
            and response.get("error_code") in (2056, "2056"))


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
    return (config.TRADING_ENABLED is not True
            or _shutdown_requested or _stop_loss_active or m.kill_switch.is_latched
            or not m.position_refresh_ready() or _rate_limit_remaining() > 0)


def _handle_sigint(signum, frame):
    _request_shutdown("Ctrl+C")


def cancel_if_resting(m: MarketState, resting: Resting, label: str):
    if config.TRADING_ENABLED is not True or not resting.is_active():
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
    resting.expires_at = None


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

    expiring = (resting.expires_at is not None
                and time.monotonic() >= resting.expires_at - 30.0)
    if (resting.is_active() and not resting.uncertain and not expiring
            and not strategy.should_requote(resting.price, resting.size, order)):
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
        resting.expires_at = time.monotonic() + 600.0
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


def _handle_missing_entry_anchor(m: MarketState, reason: str):
    deferred = m.defer_missing_entry_anchor()
    if deferred is not None:
        _, started = deferred
        if started:
            logger.warning(
                f"[{m.name}] recent entry position detected before its fill/stop anchor; "
                "retry anchor check in 3s (then one entry-history lookup if needed)"
            )
        return
    recovery = m.take_entry_recovery_request()
    if recovery is not None:
        digest, entry_side = recovery
        try:
            price = client.get_entry_first_fill_price(m.product_id, digest, entry_side)
            if price is not None and m.apply_fill(entry_side, price, digest, first_fill=True):
                logger.warning(
                    f"[{m.name}] entry anchor recovered from history: "
                    f"digest={digest} entry={price:.{m.price_decimals}f} "
                    f"position={m.projected_position():.6f}"
                )
        except Exception as exc:
            logger.warning(f"[{m.name}] single entry-history lookup failed: {exc}")
    # A fill/poll may have resolved the earlier missing-anchor snapshot.
    position, entry, side = m.stop_loss_snapshot()
    if abs(position) >= 1e-9 and (
            entry is None or entry <= 0 or side != (1 if position > 0 else -1)):
        _request_shutdown(reason)


def fixed_take_profit_order(m: MarketState):
    """D's only ordinary exit: a first-fill-anchored, post-only RO limit.

    Request the same safe oversized reduce-only quantity used by the
    original strategy so small positions clear the maker minimum. The
    venue clips execution to actual inventory; it cannot open exposure.
    """
    position, entry, side = m.stop_loss_snapshot()
    if abs(position) < 1e-9:
        return None
    if entry is None or entry <= 0 or side != (1 if position > 0 else -1):
        _handle_missing_entry_anchor(m, f"[{m.name}] non-flat position has no valid fixed stop/TP anchor")
        position, entry, side = m.stop_loss_snapshot()
        if (abs(position) < 1e-9 or entry is None or entry <= 0
                or side != (1 if position > 0 else -1)):
            return None
    distance = config.TAKE_PROFIT_BPS / 10_000.0
    price = entry * (1.0 + distance if side > 0 else 1.0 - distance)
    price = (strategy.ceil_to_step(price, m.tick_size_human) if side > 0
             else strategy.floor_to_step(price, m.tick_size_human))
    size = strategy.ceil_to_step(
        max(abs(position), m.min_notional_usd * 2.0 / price), m.lot_size_human)
    return strategy.Order(side < 0, price, size, True)


def process_new_fills(listener: NadoListener, markets_by_product: dict):
    for f in listener.get_new_fills():
        pid = f.get("product_id")
        m = markets_by_product.get(pid)
        if m is None:
            continue
        signed_delta = f["size"] if f["is_bid"] else -f["size"]
        logger.info(f"FILL: {'BUY' if f['is_bid'] else 'SELL'} {f['size']} @ {f['price']} "
                    f"product={pid} fee={f['fee']} taker={f['is_taker']} "
                    f"digest={f.get('order_digest')} exchange_ts={f.get('timestamp')} "
                    f"submission_idx={f.get('submission_idx')}")
        _, previous_stop_entry, previous_stop_side = m.stop_loss_snapshot()
        m.apply_fill(signed_delta, f["price"], f.get("order_digest"),
                     first_fill=f.get("first_fill", False))
        position, stop_entry, stop_side = m.stop_loss_snapshot()
        if stop_entry is not None and (
                previous_stop_entry is None or previous_stop_side != stop_side):
            direction = "LONG" if stop_side > 0 else "SHORT"
            distance = config.STOP_LOSS_BPS / 10_000.0
            stop_price = stop_entry * (1.0 - distance if stop_side > 0 else 1.0 + distance)
            logger.warning(
                f"[{m.name}] initial {direction} stop armed from first fill: "
                f"entry={stop_entry:.{m.price_decimals}f} "
                f"stop={stop_price:.{m.price_decimals}f} position={position:.6f}"
            )


def _triggered_stop_loss(markets: list, listener: NadoListener):
    if config.TRADING_ENABLED is not True:
        return None  # OFF is strictly observation-only, not a pause of entries alone.
    for m in markets:
        position, entry_price, entry_side = m.stop_loss_snapshot()
        if abs(position) < 1e-9:
            continue

        current_side = 1 if position > 0 else -1
        if entry_price is None or entry_price <= 0 or current_side != entry_side:
            _handle_missing_entry_anchor(m, f"[{m.name}] open position has no valid protective stop anchor")
            position, entry_price, entry_side = m.stop_loss_snapshot()
            if (abs(position) < 1e-9 or entry_price is None or entry_price <= 0
                    or entry_side != (1 if position > 0 else -1)):
                continue
            current_side = entry_side

        depth = listener.get_best_bid_ask(m.product_id)
        if depth is None:
            continue
        best_bid, best_ask = depth

        exit_price = best_bid if current_side > 0 else best_ask
        stop = m.update_protective_stop(exit_price, expected_side=current_side)
        if stop is None:
            # A fill/poll can change inventory between the two snapshots.
            position, entry_price, entry_side = m.stop_loss_snapshot()
            if abs(position) >= 1e-9 and (
                    entry_price is None or entry_price <= 0
                    or entry_side != (1 if position > 0 else -1)):
                _handle_missing_entry_anchor(m, f"[{m.name}] open position has no valid protective stop anchor")
            continue
        position, entry_price, current_side, stop_price, peak_bps, _, raised = stop
        if raised:
            logger.info(
                f"[{m.name}] trailing stop: peak={peak_bps:.2f}bps "
                f"protect={peak_bps * config.TRAILING_PROFIT_LOCK_RATIO:.2f}bps "
                f"stop={stop_price:.{m.price_decimals}f}"
            )
        triggered = (exit_price <= stop_price if current_side > 0
                     else exit_price >= stop_price)

        if triggered:
            return m, position, entry_price, stop_price, exit_price
    return None


def maybe_fire_taker(m: MarketState, fair_bid: float, fair_ask: float, best_bid: float, best_ask: float,
                      listener: NadoListener, projected_position: float):
    if not config.TAKER_ENABLED or _submission_blocked(m):
        return

    # D never adds, reduces on a new signal, or reverses an open trade.
    # Check both the caller's snapshot and current state, plus any IOC
    # still awaiting authoritative settlement/flat confirmation.
    if (abs(projected_position) >= 1e-9 or abs(m.projected_position()) >= 1e-9
            or m.entry_pending() or m.bid_resting.is_active() or m.ask_resting.is_active()):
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

    permission = None
    if config.PHOENIX_ENTRY_FILTER_ENABLED:
        entry_filter = m.phoenix_entry_filter
        permission = entry_filter.snapshot() if entry_filter is not None else None
        allowed_side = permission.side if permission is not None else 0
        signal_side = 1 if order.is_buy else -1
        if signal_side != allowed_side:
            candle_close = permission.candle_close_ms if permission is not None else None
            rejection = (signal_side, allowed_side, candle_close)
            if (rejection != m.last_phoenix_rejection
                    or now - m.last_phoenix_rejection_log_time >= config.LOG_DEBUG_MIN_INTERVAL_SEC):
                m.last_phoenix_rejection = rejection
                m.last_phoenix_rejection_log_time = now
                logger.info(
                    f"[{m.name}] PHOENIX_ENTRY_REJECT decision=SKIPPED "
                    f"side={'BUY' if order.is_buy else 'SELL'} "
                    f"size={order.size:.6f} limit={order.price!r} edge_bps={taker_edge_bps:.6f} "
                    f"permission={ {1: 'BUY', -1: 'SELL', 0: 'NONE'}[allowed_side]} "
                    f"green={permission.green if permission is not None else None} "
                    f"candle_close_ms={candle_close} timestamp_ms={int(now * 1000)}"
                )
            return  # Do not consume the taker cooldown or reserve an IOC.

    m.last_taker_fire_time = now
    if _submission_blocked(m):
        return
    with m._position_lock:
        if (abs(m.position["size"] + m.local_position_delta) >= 1e-9
                or m.entry_pending_until is not None):
            return
        m.entry_pending_until = time.monotonic() + 10.0
        m._clear_entry_tracking_locked()
        m.entry_pending_side = 1 if order.is_buy else -1
        m.entry_order_side = m.entry_pending_side
        m.position_snapshot_barrier = time.monotonic()
    try:
        if permission is not None:
            logger.info(
                f"[{m.name}] PHOENIX_ENTRY_ALLOW decision=ALLOWED_BY_FILTER "
                f"side={'BUY' if order.is_buy else 'SELL'} "
                f"size={order.size:.6f} limit={order.price!r} edge_bps={taker_edge_bps:.6f} "
                f"green={permission.green} candle_close_ms={permission.candle_close_ms} "
                "execution=SUBMITTING_IOC (not a fill confirmation)"
            )
        result = client.place_ioc_order(
            m.product_id, order.price, order.size, order.is_buy,
            price_increment_x18=m.price_increment_x18, size_increment_x18=m.size_increment_x18,
        )
        digest = result.data.digest if hasattr(result, "data") else result["data"]["digest"]
        logger.info(f"[{m.name}] taker firing: {'BUY' if order.is_buy else 'SELL'} "
                    f"{order.size:.6f} @ {order.price:.{m.price_decimals}f} (IOC) "
                    f"edge_bps={taker_edge_bps:.2f} edge_fraction={taker_edge_fraction:.2f} digest={digest}")
        if permission is not None:
            logger.debug(
                f"[{m.name}] PHOENIX_ENTRY_ORDER digest={digest} "
                f"side={'BUY' if order.is_buy else 'SELL'} green={permission.green} "
                f"candle_close_ms={permission.candle_close_ms}"
            )
        # Hold the single-entry guard through expiry even if preparing
        # or sending the request took longer than expected.
        with m._position_lock:
            m.entry_pending_until = time.monotonic() + 10.0
            m.entry_order_digest = digest
        # Reconcile inventory before ordinary order actions. The stop
        # checker is independent of this submission barrier.
        m.require_position_refresh()
    except Exception as e:
        if _is_ioc_no_cross_rejection(e):
            # The entry was definitively rejected, not possibly filled.
            # Release its pending guard only after the regular poll confirms
            # flat from a request STARTED after this response. Keep the
            # original taker cooldown and wait for a new signal; no retry.
            with m._position_lock:
                rejected_at = time.monotonic()
                m.entry_pending_until = rejected_at
                m.position_snapshot_barrier = max(m.position_snapshot_barrier, rejected_at)
            m.require_position_refresh()
            logger.info(
                f"[{m.name}] taker entry skipped: IOC did not cross (2056); "
                f"side={'BUY' if order.is_buy else 'SELL'} size={order.size:.6f} "
                f"limit={order.price!r} decision_bid={best_bid!r} decision_ask={best_ask!r} "
                f"edge_bps={taker_edge_bps:.6f}; waiting for fresh flat inventory "
                "and normal taker cooldown (no immediate retry)"
            )
            return
        if _is_rate_limit_error(e):
            _pause_for_rate_limit(e)
            return
        logger.warning(f"[{m.name}] taker order FAILED: {e}")
        m.kill_switch.report_action_failure(time.time(), detail=f"taker: {e}")
        _request_shutdown(f"[{m.name}] entry submission outcome is uncertain")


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
        refresh_started_at = time.monotonic()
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
            resumed = m.refresh_position_and_equity(position, equity, refresh_started_at)
            if resumed:
                logger.info(f"[{m.name}] inventory refreshed - order actions resumed")


def _record_cycle_bbo(m, depth, now, mode,
                      exchange_timestamp_ns=None, received_timestamp_ns=None):
    global _bbo_log_error_last_time
    try:
        bbo_recorder.record(m.product_id, depth, now, mode,
                            exchange_timestamp_ns=exchange_timestamp_ns,
                            received_timestamp_ns=received_timestamp_ns)
    except Exception as e:
        # Optional research logging must not disrupt protective execution.
        if now - _bbo_log_error_last_time >= 60.0:
            _bbo_log_error_last_time = now
            logger.warning(f"Separate BBO log write failed: {e}")


def _observe_cooldown_taker(m, fair_bid, fair_ask, best_bid, best_ask,
                            listener, projected_position, log_snapshot):
    """Evaluate the original entry without submitting or reserving inventory.

    These are sampled rejected signals, not simulated fills or new trades.
    Keep normal sizing/depth/entry guards; ignore the post-stop pause or the
    explicit observation-only switch solely to RECORD hypothetical candidates.
    """
    buy_edge = taker.buy_edge_bps(fair_bid, best_ask)
    sell_edge = taker.sell_edge_bps(fair_ask, best_bid)
    order = None
    edge_bps = fraction = 0.0
    reason = "no_entry"
    if not config.TAKER_ENABLED:
        reason = "takers_disabled"
    elif m.kill_switch.is_latched or not m.position_refresh_ready() or _rate_limit_remaining() > 0:
        reason = "other_submission_barrier"
    elif abs(projected_position) >= 1e-9 or abs(m.projected_position()) >= 1e-9:
        reason = "open_position"
    elif m.entry_pending() or m.bid_resting.is_active() or m.ask_resting.is_active():
        reason = "pending_order"
    elif time.time() - m.last_taker_fire_time < config.TAKER_COOLDOWN_SEC:
        reason = "taker_interval"
    else:
        bid_depth, ask_depth = listener.get_depth(m.product_id)
        order, edge_bps, fraction = taker.decide_taker(
            fair_bid=fair_bid, fair_ask=fair_ask, best_bid=best_bid, best_ask=best_ask,
            bid_depth=bid_depth, ask_depth=ask_depth,
            projected_position=projected_position,
            max_position_notional=m.max_notional_usd,
            max_taker_notional=m.taker_max_notional_usd,
            tick_size=m.tick_size_human, lot_size=m.lot_size_human,
            min_notional_usd=m.taker_min_notional_usd,
        )
        if order is not None:
            reason = "trading_disabled" if config.TRADING_ENABLED is not True else "stop_loss_cooldown"
    candidate_side = (1 if order.is_buy else -1) if order is not None else None
    candidate_changed = candidate_side != m.last_cooldown_signal_side
    m.last_cooldown_signal_side = candidate_side
    if log_snapshot or candidate_changed:
        details = (f"side={'BUY' if order.is_buy else 'SELL'} "
                   f"size={order.size:.6f} limit={order.price!r} "
                   f"edge_bps={edge_bps:.2f} edge_fraction={fraction:.2f}"
                   if order is not None else "candidate=NONE")
        observing = config.TRADING_ENABLED is not True
        phoenix_details = ""
        if observing and order is not None:
            if not config.PHOENIX_ENTRY_FILTER_ENABLED:
                phoenix_details = " phoenix_decision=DISABLED"
            else:
                entry_filter = m.phoenix_entry_filter
                permission = entry_filter.snapshot() if entry_filter is not None else None
                allowed_side = permission.side if permission is not None else 0
                allowed = allowed_side == candidate_side
                phoenix_details = (
                    f" phoenix_decision={'ALLOWED' if allowed else 'SKIPPED'} "
                    f"permission={ {1: 'BUY', -1: 'SELL', 0: 'NONE'}[allowed_side]} "
                    f"green={permission.green if permission is not None else None} "
                    f"candle_close_ms={permission.candle_close_ms if permission is not None else None}"
                )
        message = (
            f"[{m.name}] {'OBSERVE_SIGNAL' if observing else 'COOLDOWN_SIGNAL'} "
            f"{details} reason={reason} "
            f"buy_edge_bps={buy_edge:.2f} sell_edge_bps={sell_edge:.2f} "
            f"timestamp_ms={int(time.time() * 1000)} "
            f"remaining_sec={max(0.0, _stop_loss_cooldown_until - time.monotonic()):.1f}"
            f"{phoenix_details}" + (" execution=OBSERVE (not an order or simulated fill)" if observing else "")
        )
        if observing and order is not None:
            logger.info(message)
        else:
            logger.debug(message)


def run_one_cycle_submit(m: MarketState, listener: NadoListener, binance_listener: BinanceListener):
    observing = config.TRADING_ENABLED is not True
    blocked = _submission_blocked(m)
    snapshot = listener.get_best_bid_ask_snapshot(m.product_id)
    depth = snapshot[:2] if snapshot is not None else None
    exchange_timestamp_ns, received_timestamp_ns = snapshot[2:] if snapshot is not None else (None, None)
    now = time.time()
    _record_cycle_bbo(m, depth, now, "O" if observing else "C" if _stop_loss_active else "B" if blocked else "N",
                      exchange_timestamp_ns, received_timestamp_ns)
    if blocked and not _stop_loss_active and not observing:
        return None

    if depth is None:
        if observing:
            logger.warning(f"[{m.name}] Nado market data unavailable in observation-only mode")
        elif _stop_loss_active:
            logger.warning(f"[{m.name}] Nado market data unavailable during cooldown")
        else:
            logger.warning(f"[{m.name}] Nado market data unavailable - cancelling quotes")
            cancel_if_resting(m, m.bid_resting, "bid")
            cancel_if_resting(m, m.ask_resting, "ask")
        return None
    best_bid, best_ask = depth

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
    log_snapshot = regime_changed or (
        now_for_log - m.last_debug_log_time >= config.LOG_DEBUG_MIN_INTERVAL_SEC)
    if log_snapshot:
        m.last_debug_log_time = now_for_log
        m.last_logged_edge_regime = decision.edge_regime
        fair_mid_val = (m.fair_value.fair_bid + m.fair_value.fair_ask) / 2
        snapshot_line = (f"[{m.name}] edge_regime={decision.edge_regime} inventory_regime={decision.inventory_regime} "
                         f"fair_mid={fair_mid_val:.{m.price_decimals}f} whisper={whisper_value:+.{m.price_decimals}f} "
                         f"venue={venue_price:.{m.price_decimals}f} edge_bps={decision.signed_edge_bps:.2f} "
                         f"threshold_bps={decision.entry_threshold_bps:.2f} distance_ratio={distance_ratio:.2f} "
                         f"execution={'OBSERVE' if observing else 'COOLDOWN' if _stop_loss_active else 'NORMAL'}")
        logger.debug(snapshot_line)
        if decision.edge_regime != "Neutral":
            logger.info(snapshot_line)

    if _stop_loss_active or observing:
        _observe_cooldown_taker(m, adjusted_fair_bid, adjusted_fair_ask,
                                best_bid, best_ask, listener, projected_position, log_snapshot)
        return {"m": m}
    if _submission_blocked(m):
        return {"m": m}

    # Keep the original signal calculation/logging, but never execute
    # its dynamic maker exits or exposure-adding maker quotes in D.
    # Stop losses remain in the independent checker above this cycle.
    tp = fixed_take_profit_order(m)
    if tp is None and abs(m.projected_position()) >= 1e-9:
        return {"m": m}  # Await the entry anchor; no ordinary order actions.
    decision.bid = tp if tp is not None and tp.is_buy else None
    decision.ask = tp if tp is not None and not tp.is_buy else None
    had_resting = m.bid_resting.is_active() or m.ask_resting.is_active()
    apply_side(m, m.bid_resting, decision.bid, "bid")
    apply_side(m, m.ask_resting, decision.ask, "ask")

    # A completed TP can leave an oversized RO remainder resting. Clear
    # it before a new position, then reconcile inventory before entry.
    if abs(projected_position) < 1e-9 and had_resting:
        m.require_position_refresh()
        return {"m": m}

    maybe_fire_taker(m, adjusted_fair_bid, adjusted_fair_ask, best_bid, best_ask, listener, projected_position)
    return {"m": m}


def _clear_local_resting(m: MarketState):
    for resting in (m.bid_resting, m.ask_resting):
        resting.price = None
        resting.size = None
        resting.digest = None
        resting.uncertain = False
        resting.expires_at = None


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


def _submit_stop_loss_close(m: MarketState, position: float, exit_price: float,
                            slippage_bps: float, attempt: int):
    """Submit a reduce-only close using an already-known position/quote.

    No cancellation, inventory/price queries, rate-limit wait or sleep
    precedes this submission. Keep the existing oversized RO quantity
    so small positions pass the venue minimum; execution clips to inventory.
    """
    if (not math.isfinite(position) or abs(position) < 1e-9
            or not math.isfinite(exit_price) or exit_price <= 0):
        raise ValueError("Stop-loss close requires a valid position and executable price")
    is_buy = position < 0
    slippage = slippage_bps / 10_000.0
    close_price = exit_price * (1.0 + slippage if is_buy else 1.0 - slippage)
    if not math.isfinite(close_price) or close_price <= 0:
        raise ValueError("Stop-loss execution limit must be positive and finite")
    close_size = max(abs(position), (m.min_notional_usd * 2.0) / close_price)
    submitted_at_ms = int(time.time() * 1000)
    started = time.monotonic()
    result = client.place_ioc_order(
        m.product_id, close_price, close_size, is_buy,
        price_increment_x18=m.price_increment_x18,
        size_increment_x18=m.size_increment_x18,
        reduce_only=True,
    )
    digest = result.data.digest if hasattr(result, "data") else result["data"]["digest"]
    logger.warning(
        f"[{m.name}] stop-loss reduce-only IOC: {'BUY' if is_buy else 'SELL'} "
        f"{close_size:.6f} @ {close_price:.{m.price_decimals}f} "
        f"remaining={abs(position):.6f} reference={exit_price!r} "
        f"slippage_bps={slippage_bps:g} attempt={attempt} "
        f"submitted_at_ms={submitted_at_ms} "
        f"response_ms={(time.monotonic() - started) * 1000:.3f} digest={digest}"
    )


def _close_stop_loss_position(m: MarketState, position: float, exit_price: float) -> bool:
    """Close first; confirm flat before TP cancellation and other cleanup.

    An accepted IOC is not proof of a full fill. Partial/unfilled orders,
    uncertain responses and verification failures retain SL priority and
    retry until a fresh inventory query confirms flat or shutdown is requested.
    """
    side = 1 if position > 0 else -1
    slippage_bps = min(config.STOP_LOSS_CLOSE_SLIPPAGE_BPS,
                       config.STOP_LOSS_CLOSE_MAX_SLIPPAGE_BPS)
    attempt = 0
    while True:
        attempt += 1
        try:
            _submit_stop_loss_close(m, position, exit_price, slippage_bps, attempt)
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            elif _is_reduce_only_position_error(e):
                logger.info(f"[{m.name}] SL found no reducible position - verifying inventory")
            else:
                logger.warning(f"[{m.name}] stop-loss close attempt {attempt} FAILED: {e}")

        try:
            remaining = client.get_position_size(m.product_id)
            if not math.isfinite(remaining):
                raise ValueError("Non-finite stop-loss inventory response")
            if abs(remaining) < 1e-9:
                # Reject old in-flight polls/fills before post-close TP cleanup.
                # Do not clear the anchor merely because submission succeeded.
                m.set_verified_flat()
                logger.info(f"[{m.name}] stop-loss verified: position is flat")
                return True
            if side != (1 if remaining > 0 else -1):
                logger.critical(f"[{m.name}] unexpected opposite inventory during SL: {remaining}")
                return False
            position = remaining
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
            else:
                logger.warning(f"[{m.name}] stop-loss inventory verification FAILED: {e}")

        if _shutdown_requested:
            logger.critical(f"[{m.name}] SL interrupted before flat could be confirmed")
            return False
        slippage_bps = min(slippage_bps * 2.0, config.STOP_LOSS_CLOSE_MAX_SLIPPAGE_BPS)
        # This delay is only between retries, after the first protective IOC.
        time.sleep(config.SHUTDOWN_RETRY_SEC)
        _wait_for_rate_limit_pause()
        try:
            market_price = client.get_market_price(m.product_id)
            field = "ask_x18" if side < 0 else "bid_x18"
            price_x18 = getattr(market_price, field) if hasattr(market_price, field) else market_price[field]
            current_exit = float(price_x18) / 1e18
            if not math.isfinite(current_exit) or current_exit <= 0:
                raise ValueError("Invalid stop-loss retry quote")
            exit_price = current_exit
        except Exception as e:
            if _is_rate_limit_error(e):
                _pause_for_rate_limit(e)
                _wait_for_rate_limit_pause()
            else:
                # Losing the price query must not suppress a protective close.
                # Retain the last valid reference with the wider execution limit.
                logger.warning(f"[{m.name}] SL retry quote unavailable; using last valid quote: {e}")
        if _shutdown_requested:
            logger.critical(f"[{m.name}] SL interrupted before flat could be confirmed")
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
    for market in markets:
        market.last_cooldown_signal_side = None
    logger.warning(
        f"[{m.name}] STOP LOSS triggered: position={position:.6f} "
        f"first_entry={entry_price:.{m.price_decimals}f} "
        f"stop={stop_price:.{m.price_decimals}f} "
        f"executable_exit={exit_price:.{m.price_decimals}f}"
    )

    if not _close_stop_loss_position(m, position, exit_price):
        _request_shutdown(f"[{m.name}] stop-loss position could not be verified flat")
        return False

    # Only after the triggered position is confirmed flat may the ordinary
    # cancellation/verification sequence run. General shutdown stays unchanged.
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


def _finish_stop_loss_cooldown(markets: list, listener: NadoListener,
                               binance_listener: BinanceListener) -> bool:
    global _stop_loss_active, _stop_loss_cooldown_until

    while not _shutdown_requested:
        remaining = _stop_loss_cooldown_until - time.monotonic()
        if remaining <= 0:
            break
        for m in markets:
            try:
                run_one_cycle_submit(m, listener, binance_listener)
            except Exception as e:
                logger.warning(f"[{m.name}] cooldown cycle error: {e}")
                m.kill_switch.report_action_failure(time.time(), detail=f"cooldown cycle error: {e}")
            if m.kill_switch.is_latched:
                _request_shutdown(f"[{m.name}] kill switch during cooldown")
                break
        remaining = _stop_loss_cooldown_until - time.monotonic()
        if not _shutdown_requested and remaining > 0:
            listener.wait_for_update(min(config.POLL_INTERVAL_SEC, remaining))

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


def _observation_startup_is_clear(markets: list) -> bool:
    """OFF never cancels/closes anything; refuse to abandon existing exposure."""
    try:
        refresh_started_at = time.monotonic()
        info = client.get_subaccount_info()
        balances = info.perp_balances if hasattr(info, "perp_balances") else info["perp_balances"]
        for m in markets:
            for balance in balances:
                product_id = balance.product_id if hasattr(balance, "product_id") else balance["product_id"]
                if product_id != m.product_id:
                    continue
                entry = balance.balance if hasattr(balance, "balance") else balance["balance"]
                amount = entry.amount if hasattr(entry, "amount") else entry["amount"]
                if int(str(amount)) != 0:
                    logger.critical(
                        f"[{m.name}] cannot start with TRADING_ENABLED=False: position is open. "
                        "Close it first or restart with trading ON; OFF supplies no SL/TP protection. "
                        "No order action was sent."
                    )
                    return False
            if client.get_open_orders(m.product_id):
                logger.critical(
                    f"[{m.name}] cannot start with TRADING_ENABLED=False: exchange orders are open. "
                    "Clear them first; OFF never cancels orders. No order action was sent."
                )
                return False
        # Reuse the verified flat startup read rather than delaying observation
        # until the first periodic account poll. No hypothetical fills are created.
        for m in markets:
            m.refresh_position_and_equity({"size": 0.0, "entry_price": None}, None,
                                          refresh_started_at=refresh_started_at)
        return True
    except Exception as e:
        logger.critical(f"Cannot verify flat/no-orders observation-only startup: {e}; refusing to start.")
        return False


def main():
    signal.signal(signal.SIGINT, _handle_sigint)

    if not isinstance(config.TRADING_ENABLED, bool):
        logger.critical("TRADING_ENABLED must be exactly True or False; refusing to start.")
        return
    if not config.MARKETS:
        logger.warning("config.MARKETS is empty - nothing to trade.")
        return

    missing_binance = [name for name in config.MARKETS if name not in config.BINANCE_SYMBOLS]
    if missing_binance and config.PHOENIX_ENTRY_FILTER_ENABLED:
        logger.critical(f"Phoenix needs a Binance candle symbol for: {', '.join(missing_binance)}")
        return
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

    logger.info(f"{'Trading' if config.TRADING_ENABLED else 'Observing'} "
                f"{len(markets)} market(s): {', '.join(m.name for m in markets)}")
    for m in markets:
        logger.info(f"  [{m.name}] position_notional_ceiling=${m.max_notional_usd:.2f} "
                    f"taker_order_range=${m.taker_min_notional_usd:.2f}-${m.taker_max_notional_usd:.2f} "
                    f"leverage={m.leverage}x (margin not auto-enforced - see config.py)")
    logger.info(
        f"Maker entries {'ENABLED' if config.MAKER_ENTRY_ENABLED else 'DISABLED'}; "
        f"D: initial {config.STOP_LOSS_BPS}bps taker SL; "
        f"trailing activates at +{config.TRAILING_ACTIVATION_BPS}bps, "
        f"protects {config.TRAILING_PROFIT_LOCK_RATIO:.0%} of peak profit / "
        f"{config.TAKE_PROFIT_BPS}bps reduce-only maker TP; "
        "no BE, partial TP, signal exits, additions or reversals"
    )
    logger.info(
        f"SL execution: close first, TP cleanup after flat; IOC allowance="
        f"{config.STOP_LOSS_CLOSE_SLIPPAGE_BPS:g}bps initially / "
        f"{config.STOP_LOSS_CLOSE_MAX_SLIPPAGE_BPS:g}bps maximum on retries; "
        "retry remainder until inventory confirms flat"
    )
    logger.info(
        "Separate BBO history: nado_bbo_v2.csv (UTC timestamp_ms, product_id, bid, ask, mode, "
        "exchange_timestamp_ns, received_timestamp_ns); "
        f"changes + {config.BBO_LOG_HEARTBEAT_SEC:g}s heartbeat, "
        f"{config.BBO_LOG_MAX_BYTES / 1048576:g}MiB chunks / "
        f"{config.BBO_LOG_BACKUP_COUNT} gzip backups; "
        "stop-loss cooldown keeps calculations/logging running, no submissions"
    )
    if config.TAKER_ENABLED:
        logger.info(f"Taker ENABLED: required_edge={config.TAKER_REQUIRED_EDGE_BPS}bps "
                    f"full_size_edge={config.TAKER_FULL_SIZE_EDGE_BPS}bps "
                    f"extra_slippage_ticks={config.TAKER_EXTRA_SLIPPAGE_TICKS}")

    if not config.TRADING_ENABLED:
        logger.warning(
            "TRADING_ENABLED=False: OBSERVATION ONLY. Feeds, EMA/whisper, Phoenix, "
            "signals and BBO logs stay live; zero order actions, including SL/TP and Ctrl+C cleanup. "
            "Configured markets must be flat and have no open orders before startup. "
            "This is not position-protection mode; do not manually open positions while OFF."
        )
        if not _observation_startup_is_clear(markets):
            return
    elif not config.MAKER_ENTRY_ENABLED:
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

    if config.PHOENIX_ENTRY_FILTER_ENABLED:
        logger.info(
            f"Phoenix GREEN entry filter ENABLED: completed Binance 1m candles; "
            f"BUY < {config.PHOENIX_GREEN_BUY_BELOW:g}, SELL > {config.PHOENIX_GREEN_SELL_ABOVE:g}; "
            "cached permission for one minute; unavailable/stale data blocks entries only"
        )
        for m in markets:
            m.phoenix_entry_filter = PhoenixEntryFilter(
                m.name, m.binance_symbol, logger, update_event=update_event,
                buy_below=config.PHOENIX_GREEN_BUY_BELOW,
                sell_above=config.PHOENIX_GREEN_SELL_ABOVE,
                master=config.PHOENIX_MASTER, time1=config.PHOENIX_TIME1, time2=config.PHOENIX_TIME2,
            )
            m.phoenix_entry_filter.start()

    stop_event = threading.Event()
    poll_thread = threading.Thread(target=_position_poll_loop, args=(markets, stop_event), daemon=True)
    poll_thread.start()

    markets_by_product = {m.product_id: m for m in markets}

    logger.info("Waiting for initial market data...")
    time.sleep(3.0)

    try:
        while not _shutdown_requested:
            process_new_fills(listener, markets_by_product)
            stop_loss_trigger = _triggered_stop_loss(markets, listener) if config.TRADING_ENABLED else None
            if stop_loss_trigger is not None:
                if not _start_stop_loss_cooldown(markets, stop_loss_trigger):
                    break
                if not _finish_stop_loss_cooldown(markets, listener, binance_listener):
                    break
                continue

            remaining = _rate_limit_remaining()
            if remaining > 0 and config.TRADING_ENABLED:
                # Price changes must still wake the SL checker during an
                # ordinary-order pause; normal submissions remain blocked.
                listener.wait_for_update(min(config.POLL_INTERVAL_SEC, remaining))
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
        if not config.TRADING_ENABLED:
            logger.info("Observation-only shutdown: no orders placed, cancelled or closed by this process.")
        elif _verified_emergency_cleanup(markets):
            logger.info("Clean shutdown complete: all orders cancelled and all positions flat.")
        else:
            logger.critical("EMERGENCY SHUTDOWN INCOMPLETE - inspect remaining orders and positions immediately.")
        for m in markets:
            if m.phoenix_entry_filter is not None:
                m.phoenix_entry_filter.stop()
        bbo_recorder.close()


if __name__ == "__main__":
    main()
