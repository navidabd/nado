"""
Maintains a persistent WebSocket connection to Binance USD-M Futures'
bookTicker stream (top-of-book only) for every configured market.

STATUS AS OF THIS PASS: feeds binance_whisper.py's fast/slow EMA pair
(see main.py's run_one_cycle_submit) - a small, optional, fast-
reacting momentum adjustment added on top of Decibel's own (self-
referential) fair value. This is NOT the same as the old design this
project used earlier, where Binance's absolute price level fed
fair_value.py's EMA directly - that caused a persistent, non-reverting
structural bias (ZEC's edge sat negative essentially an entire
session) and was replaced with Decibel's own book as the base. The
whisper only ever uses the CHANGE in Binance's price over a short
window, never its absolute level, specifically so that structural
basis can't creep back in - see binance_whisper.py for the full
reasoning, including the real markout evidence (negative entry markout
at every horizon, 69% of fills underwater within 100ms) that this is
meant to address.

For context, kept from the previous version of this file - the
reasoning that originally justified using Binance's price level
directly (superseded by the above for the price LEVEL, but the
underlying lead-lag measurement itself is still relevant background
for the whisper's timing parameters):

- The real Rust source's production config (apps/mm-prod/trading.json)
  tagged Binance as the `pricing` venue and a separate, real, live
  MAINNET venue (ZeroOne) as `trading` - i.e. the original strategy
  was built around sourcing SOME signal from a leading external venue.
- The lead-lag measurement behind this (see test_tob_lead_lag.py,
  ~784ms median lead) was run against Decibel testnet - and,
  independently, test_depth_latency.py measured Decibel's own feed
  delivering updates with ~780ms median latency, which is suspiciously
  close to the same number. That raises a real question of whether
  the original "Binance leads" framing was actually "Decibel is slow
  at telling anyone, including itself" - worth keeping in mind for
  the planned delta-layer design, not something to assume either way
  yet.

Uses the routed /public WebSocket path Binance moved to in 2026 (the
older unrouted wss://fstream.binance.com/ws/... form was decommissioned
2026-04-23 per Binance's own migration notice) - see
test_binance_bookticker.py for how this was first confirmed working.

Shares an update_event with OrderbookListener (both passed the same
threading.Event from main.py) so the main loop wakes on whichever feed
updates first - usually Binance, per the lead-lag data above.

Runs in its own background thread with its own asyncio event loop,
same pattern as orderbook_ws.py, so main.py stays synchronous.
"""

import asyncio
import json
import threading
import time

import websockets

BINANCE_WS_BASE = "wss://fstream.binance.com/public/ws"

# How long a Binance sample can go without a fresh update before it's
# treated as stale and no longer safe to feed into fair value - matches
# the original Rust codebase's real production default
# (cache.market_stale_after_ms: 5000 in apps/mm-prod/trading.json) for
# the same underlying concern: don't silently act on data that's
# stopped updating, whether from a dead connection or a quiet market.
STALE_AFTER_SEC = 5.0


class BinanceListener:
    def __init__(self, symbol_by_market: dict, update_event: threading.Event = None):
        """symbol_by_market: {decibel_market_name: binance_symbol_lowercase},
        e.g. {"SOL/USD": "solusdt", "ZEC/USD": "zecusdt", "XRP/USD":
        "xrpusdt", "HYPE/USD": "hypeusdt"} - see config.BINANCE_SYMBOLS.
        Pass the SAME threading.Event used by OrderbookListener so the
        main loop wakes on either feed, not just Decibel's."""
        self.symbol_by_market = dict(symbol_by_market)
        self._lock = threading.Lock()
        self._latest = {}  # market_name -> (best_bid, best_ask, received_at)
        self._thread = None
        self._update_event = update_event if update_event is not None else threading.Event()

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def get_best_bid_ask(self, market_name):
        """Returns (best_bid, best_ask), or None if nothing received yet
        OR the last update is older than STALE_AFTER_SEC - callers must
        treat None as 'not safe to act on right now', same contract as
        OrderbookListener.get_best_bid_ask."""
        with self._lock:
            entry = self._latest.get(market_name)
        if entry is None:
            return None
        best_bid, best_ask, received_at = entry
        if time.time() - received_at > STALE_AFTER_SEC:
            return None
        return best_bid, best_ask

    def _run(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(self._listen_forever())

    async def _listen_forever(self):
        while True:
            try:
                await self._connect_and_listen()
            except Exception as e:
                print(f"[binance_ws] connection error: {e!r} - reconnecting in 5s")
                await asyncio.sleep(5)

    async def _connect_and_listen(self):
        streams = "/".join(f"{sym}@bookTicker" for sym in self.symbol_by_market.values())
        url = f"{BINANCE_WS_BASE}/{streams}"
        # Binance's own payload reports the symbol in UPPERCASE (e.g.
        # "SOLUSDT") regardless of the lowercase form used in the
        # stream URL - build the reverse lookup accordingly.
        symbol_to_market = {sym.upper(): name for name, sym in self.symbol_by_market.items()}

        async with websockets.connect(url) as ws:
            print(f"[binance_ws] subscribed to bookTicker for {len(self.symbol_by_market)} market(s)")
            async for raw in ws:
                self._handle_message(raw, symbol_to_market)

    def _handle_message(self, raw, symbol_to_market):
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        symbol = msg.get("s")
        bid, ask = msg.get("b"), msg.get("a")
        if not symbol or bid is None or ask is None:
            return

        market_name = symbol_to_market.get(symbol)
        if market_name is None:
            return

        try:
            best_bid = float(bid)
            best_ask = float(ask)
        except (TypeError, ValueError):
            return

        with self._lock:
            self._latest[market_name] = (best_bid, best_ask, time.time())
        self._update_event.set()