"""
Persistent WebSocket connection to Nado's subscriptions endpoint,
maintaining live best bid/ask, reconstructed order book depth, and
fill tracking per configured product. Replaces orderbook_ws.py.

Unlike nado_client.py's assumptions about the SDK's execute-side method
names, everything in this file is built directly from FULLY confirmed
message schemas (the Streams and Events doc pages gave complete,
concrete JSON examples for every stream used here) - this file carries
much higher confidence than the signing/order-placement side.

Uses best_bid_offer (not book_depth) as the primary feed for
fair_value/venue_price - it's lighter, fires only on real top-of-book
changes, and is exactly the "real-time top of book" Decibel's depth
topic provided. book_depth is ALSO subscribed to, purely to give
taker.py's liquidity check (cumulative_size_through_price) real depth
to size against - skipping this would silently neuter that safety
check, not just simplify it.

All prices/sizes over the wire are x18 fixed-point strings (confirmed:
"multiply by 10^18" is stated as a blanket rule for every event in
this stream, not per-field) - converted to plain floats immediately on
receipt so nothing downstream needs to know about x18 at all.
"""

import asyncio
import json
import threading
import time

import websockets

import config

X18 = 10 ** 18


def _from_x18(s) -> float:
    return float(s) / X18


class NadoListener:
    def __init__(self, product_ids: list, subaccount_hex: str = None, update_event: threading.Event = None):
        """product_ids: list of Nado product_id ints to track (e.g. [30] for PUMP).
        subaccount_hex: our own subaccount's 32-byte hex - if given, also
        tracks fills for it. update_event: shared with other listeners
        (e.g. BinanceListener) so main.py's loop wakes on whichever feed
        updates first, same pattern as the Decibel version."""
        self.product_ids = product_ids
        self.subaccount_hex = subaccount_hex
        self._lock = threading.Lock()
        self._connected = False
        self._latest_bbo = {}       # product_id -> (bid, ask, exchange_ns, received_ns)
        self._book_bids = {pid: {} for pid in product_ids}   # product_id -> {price: qty}
        self._book_asks = {pid: {} for pid in product_ids}
        self._last_max_ts = {pid: None for pid in product_ids}  # for gap detection
        self._new_fills = []
        self._seen_fills = {}  # bounded, persists across reconnects
        self._thread = None
        self._update_event = update_event if update_event is not None else threading.Event()

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def seed_from_rest(self, product_id: int, bid: float, ask: float):
        """Bootstraps the initial best bid/ask from a REST snapshot so
        the strategy doesn't have to wait for the first best_bid_offer
        WebSocket event to arrive. CONFIRMED (Nado's own docs) that
        event only fires when the top-of-book actually CHANGES - it's
        not a heartbeat/snapshot-on-connect. If the book happens to be
        quiet right when we connect, waiting for it could take a long,
        unpredictable time even though a perfectly valid current price
        already exists on the exchange the whole time. Called once at
        startup in main.py, using get_market_price (already confirmed
        working) - the WebSocket then keeps this updated from here on."""
        with self._lock:
            # REST snapshots do not supply the BBO event timestamp.
            self._latest_bbo[product_id] = (bid, ask, None, time.time_ns())

    def get_best_bid_ask(self, product_id: int):
        """Returns the latest BBO while the WebSocket is connected.

        This stream only publishes when the top of book changes, so the
        age of the latest value isn't a connection-health signal.
        """
        snapshot = self.get_best_bid_ask_snapshot(product_id)
        return snapshot[:2] if snapshot is not None else None

    def get_best_bid_ask_snapshot(self, product_id: int):
        """Return prices and their exchange/receipt timestamps atomically.

        Both timestamps are Unix UTC nanoseconds. Exchange time is None
        for REST seeds or BBO events without a valid timestamp.
        """
        with self._lock:
            connected = self._connected
            entry = self._latest_bbo.get(product_id)
        if not connected or entry is None:
            return None
        return entry

    def get_depth(self, product_id: int):
        """Returns (bid_levels, ask_levels) as lists of (price, qty)
        tuples, sorted best-first - same shape taker.py's
        cumulative_size_through_price already expects, so taker.py
        itself needs zero changes to work against this."""
        with self._lock:
            bids = sorted(self._book_bids.get(product_id, {}).items(), key=lambda x: -x[0])
            asks = sorted(self._book_asks.get(product_id, {}).items(), key=lambda x: x[0])
        return bids, asks

    def get_new_fills(self):
        with self._lock:
            fills, self._new_fills = self._new_fills, []
        return fills

    def wait_for_update(self, timeout: float):
        fired = self._update_event.wait(timeout)
        self._update_event.clear()
        return fired

    def _run(self):
        loop = asyncio.new_event_loop()
        asyncio.set_event_loop(loop)
        loop.run_until_complete(self._listen_forever())

    async def _listen_forever(self):
        while True:
            try:
                await self._connect_and_listen()
            except Exception as e:
                print(f"[nado_ws] connection error: {e!r} - reconnecting in 5s")
            finally:
                with self._lock:
                    self._connected = False
                    self._latest_bbo.clear()
                    self._book_bids = {pid: {} for pid in self.product_ids}
                    self._book_asks = {pid: {} for pid in self.product_ids}
                    self._last_max_ts = {pid: None for pid in self.product_ids}
                self._update_event.set()
            await asyncio.sleep(5)

    async def _connect_and_listen(self):
        # Confirmed requirement from the Subscriptions doc: this header
        # must be set, and pings are required every 30s to stay alive.
        async with websockets.connect(
            config.SUBSCRIPTIONS_WS_URL,
            extra_headers={"Sec-WebSocket-Extensions": "permessage-deflate"},
        ) as ws:
            for pid in self.product_ids:
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "stream": {"type": "best_bid_offer", "product_id": pid},
                    "id": pid * 10 + 1,
                }))
                await ws.send(json.dumps({
                    "method": "subscribe",
                    "stream": {"type": "book_depth", "product_id": pid},
                    "id": pid * 10 + 2,
                }))
                if self.subaccount_hex:
                    await ws.send(json.dumps({
                        "method": "subscribe",
                        "stream": {"type": "fill", "product_id": pid, "subaccount": self.subaccount_hex},
                        "id": pid * 10 + 3,
                    }))
            with self._lock:
                self._connected = True
            self._update_event.set()
            print(f"[nado_ws] subscribed to best_bid_offer + book_depth for {len(self.product_ids)} "
                  f"product(s)" + (" + fill" if self.subaccount_hex else ""))

            asyncio.create_task(self._ping_loop(ws))

            async for raw in ws:
                self._handle_message(raw)

    async def _ping_loop(self, ws):
        """Confirmed requirement: ping frames every 30s to keep the
        connection alive. Using the documented ping/pong control
        message rather than a raw WS-protocol ping, since that's what
        the docs describe for this endpoint specifically."""
        while True:
            await asyncio.sleep(20)
            try:
                await ws.send(json.dumps({"method": "ping", "id": 0, "client_time": str(int(time.time() * 1000))}))
            except Exception:
                return

    def _handle_message(self, raw):
        received_timestamp_ns = time.time_ns()
        try:
            msg = json.loads(raw)
        except json.JSONDecodeError:
            return

        msg_type = msg.get("type")
        if msg_type == "best_bid_offer":
            self._handle_bbo(msg, received_timestamp_ns)
        elif msg_type == "book_depth":
            self._handle_book_depth(msg)
        elif msg_type == "fill":
            self._handle_fill(msg)
        # "result"/"id" acks from subscribe/ping requests are ignored -
        # nothing in main.py needs them.

    def _handle_bbo(self, msg, received_timestamp_ns=None):
        if received_timestamp_ns is None:
            received_timestamp_ns = time.time_ns()
        pid = msg.get("product_id")
        if pid is None:
            return
        try:
            bid = _from_x18(msg["bid_price"])
            ask = _from_x18(msg["ask_price"])
        except (KeyError, TypeError, ValueError):
            return
        try:
            exchange_timestamp_ns = int(msg["timestamp"])
            if exchange_timestamp_ns <= 0:
                exchange_timestamp_ns = None
        except (KeyError, TypeError, ValueError):
            exchange_timestamp_ns = None
        with self._lock:
            self._latest_bbo[pid] = (bid, ask, exchange_timestamp_ns, received_timestamp_ns)
        self._update_event.set()

    def _handle_book_depth(self, msg):
        pid = msg.get("product_id")
        if pid is None or pid not in self._book_bids:
            return

        # Gap detection, per the documented protocol: if this event's
        # last_max_timestamp doesn't match the max_timestamp we last
        # processed, we missed something. Confirmed behavior on a gap:
        # clear the local book and rebuild from scratch on the next
        # events, rather than silently trading on a book we know is
        # wrong - the docs' own recommended recovery is a fresh
        # snapshot + replay, but a full REST re-sync is deferred here
        # for simplicity (starting flat, low stakes) - clearing and
        # letting it rebuild from live diffs is the honest middle
        # ground for a first version, not a silent shortcut.
        prev_max = self._last_max_ts.get(pid)
        last_max = msg.get("last_max_timestamp")
        if prev_max is not None and last_max is not None and str(last_max) != str(prev_max):
            with self._lock:
                self._book_bids[pid] = {}
                self._book_asks[pid] = {}
            print(f"[nado_ws] book_depth gap detected for product {pid} - local book cleared, rebuilding")

        with self._lock:
            for price_s, qty_s in msg.get("bids", []):
                price = _from_x18(price_s)
                qty = _from_x18(qty_s)
                if qty <= 0:
                    self._book_bids[pid].pop(price, None)
                else:
                    self._book_bids[pid][price] = qty
            for price_s, qty_s in msg.get("asks", []):
                price = _from_x18(price_s)
                qty = _from_x18(qty_s)
                if qty <= 0:
                    self._book_asks[pid].pop(price, None)
                else:
                    self._book_asks[pid][price] = qty
            self._last_max_ts[pid] = msg.get("max_timestamp")

    def _handle_fill(self, msg):
        # Field names here are taken directly from the confirmed Fill
        # event schema (product_id, price, filled_qty, is_bid, is_taker,
        # fee, order_digest) - not a guess, unlike orderbook_ws.py's
        # original fill handler which had to guess before being
        # confirmed live.
        try:
            fill = {
                "product_id": msg["product_id"],
                "price": _from_x18(msg["price"]),
                "size": _from_x18(msg["filled_qty"]),
                "is_bid": msg["is_bid"],
                "is_taker": msg["is_taker"],
                "fee": _from_x18(msg.get("fee", "0")),
                "order_digest": msg.get("order_digest"),
                "timestamp": msg.get("timestamp"),
                "submission_idx": msg.get("submission_idx"),
                "first_fill": False,
            }
            # Integer x18 arithmetic distinguishes the FIRST partial fill
            # from later fills even when notifications arrive out of order.
            if all(msg.get(k) is not None for k in ("filled_qty", "remaining_qty", "original_qty")):
                filled = abs(int(msg["filled_qty"]))
                remaining = abs(int(msg["remaining_qty"]))
                original = abs(int(msg["original_qty"]))
                fill["first_fill"] = filled > 0 and filled + remaining == original
            fill["size"] = abs(fill["size"])
        except (KeyError, TypeError, ValueError):
            return
        with self._lock:
            # A match batch can contain multiple fills for the same order;
            # remaining_qty is needed in addition to submission_idx.
            key = (fill["order_digest"], fill["submission_idx"], msg.get("remaining_qty"))
            if all(part is not None for part in key):
                if key in self._seen_fills:
                    return
                self._seen_fills[key] = None
                if len(self._seen_fills) > 4096:
                    self._seen_fills.pop(next(iter(self._seen_fills)))
            self._new_fills.append(fill)
        self._update_event.set()
