"""Closed Binance 1m candles -> cached Phoenix GREEN entry permission.

Only wt1 = tradition(hlc3) from the supplied Pine v4 script is calculated.
All HTTP/WebSocket work and oscillator updates stay off the trading thread.
Permission is BUY (+1), SELL (-1), or NONE (0), for one minute after close.
"""

import asyncio
from collections import deque
from dataclasses import dataclass
import json
import math
import threading
import time
from urllib.parse import urlencode
from urllib.request import urlopen

import websockets


MINUTE_MS = 60_000
HISTORY_CANDLES = 1000
MIN_HISTORY_CANDLES = 100
REST_URL = "https://fapi.binance.com/fapi/v1/klines"
WS_BASE = "wss://fstream.binance.com/market/ws"


class _Average:
    def __init__(self, alpha, seed_length=1):
        self.alpha = alpha
        self.seed_length = seed_length
        self.seed = []
        self.value = None

    def update(self, value):
        if value is None or not math.isfinite(value):
            return self.value  # Pine averages ignore unavailable observations.
        if self.value is None:
            self.seed.append(value)
            if len(self.seed) == self.seed_length:
                self.value = sum(self.seed) / self.seed_length
                self.seed.clear()
        else:
            self.value = self.alpha * value + (1 - self.alpha) * self.value
        return self.value


class PhoenixGreen:
    """Incremental tci + 3-bar money flow + Wilder RSI; no red/blue lines."""

    def __init__(self, master=9, time1=6, time2=3):
        self.source_ema = _Average(2 / (master + 1))
        self.deviation_ema = _Average(2 / (master + 1))
        self.tci_ema = _Average(2 / (time1 + 1))
        self.rsi_up = _Average(1 / time2, time2)
        self.rsi_down = _Average(1 / time2, time2)
        self.money_flow = deque(maxlen=time2)
        self.time2 = time2
        self.previous_source = None

    def update(self, high, low, close, volume):
        if (not all(math.isfinite(v) for v in (high, low, close, volume))
                or low <= 0 or not low <= close <= high or volume < 0):
            raise ValueError("invalid Phoenix candle prices/volume")
        source = (high + low + close) / 3
        deviation = source - self.source_ema.update(source)
        denominator = self.deviation_ema.update(abs(deviation))
        normalized = deviation / (0.025 * denominator) if denominator else None
        tci = self.tci_ema.update(normalized)

        change = source - self.previous_source if self.previous_source is not None else None
        self.previous_source = source
        up = self.rsi_up.update(max(change, 0) if change is not None else None)
        down = self.rsi_down.update(max(-change, 0) if change is not None else None)
        if change is not None:
            self.money_flow.append((volume * source if change > 0 else 0,
                                    volume * source if change < 0 else 0))
        if tci is None or up is None or down is None or len(self.money_flow) < self.time2:
            return None
        money_up = sum(v[0] for v in self.money_flow)
        money_down = sum(v[1] for v in self.money_flow)
        if money_up + money_down == 0 or up + down == 0:
            return None
        # Pine v4 rsi(series, series) in mf() is a ratio, NOT another RSI.
        mf = 100 * money_up / (money_up + money_down)
        rsi = 100 * up / (up + down)
        return (tci + 50 + mf + rsi) / 3


@dataclass(frozen=True)
class EntryPermission:
    side: int = 0
    green: float | None = None
    candle_close_ms: int | None = None
    valid_until_ms: int | None = None


class PhoenixEntryFilter:
    def __init__(self, market_name, symbol, logger, update_event=None,
                 buy_below=20.0, sell_above=80.0, master=9, time1=6, time2=3):
        self.market_name = market_name
        self.symbol = symbol.lower()
        self.logger = logger
        self.update_event = update_event
        self.buy_below = buy_below
        self.sell_above = sell_above
        self.parameters = (master, time1, time2)
        self.oscillator = PhoenixGreen(*self.parameters)
        self.last_open_ms = None
        self._permission = EntryPermission()
        self._stop = threading.Event()
        self._thread = None

    def snapshot(self, now=None):
        """Constant-time cached read: no I/O, calculation, locks, or waiting."""
        state = self._permission  # An immutable object is published atomically.
        now_ms = (time.time() if now is None else now) * 1000
        if (state.candle_close_ms is not None
                and state.candle_close_ms <= now_ms < state.valid_until_ms):
            return state
        return EntryPermission(0, state.green, state.candle_close_ms, state.valid_until_ms)

    def _publish(self, candle_close_ms, green):
        side = 0
        if green is not None and math.isfinite(green):
            side = 1 if green < self.buy_below else (-1 if green > self.sell_above else 0)
        self._permission = EntryPermission(side, green, candle_close_ms,
                                           candle_close_ms + MINUTE_MS)
        self.logger.info(
            "[%s] PHOENIX_CANDLE source=BINANCE_1M candle_close_ms=%s green=%s "
            "permission=%s valid_until_ms=%s",
            self.market_name, candle_close_ms, green,
            {1: "BUY", -1: "SELL", 0: "NONE"}[side], candle_close_ms + MINUTE_MS,
        )
        if self.update_event is not None:
            self.update_event.set()

    def _seed_history(self, rows, now_ms):
        closed = sorted((r for r in rows if int(r[0]) + MINUTE_MS <= now_ms),
                        key=lambda r: int(r[0]))
        if len(closed) < MIN_HISTORY_CANDLES:
            raise ValueError("insufficient completed Phoenix warmup candles")
        oscillator = PhoenixGreen(*self.parameters)
        previous = None
        for r in closed:
            opened = int(r[0])
            if (opened % MINUTE_MS or int(r[6]) != opened + MINUTE_MS - 1
                    or (previous is not None and opened != previous + MINUTE_MS)):
                raise ValueError("gap or invalid timestamp in Phoenix history")
            green = oscillator.update(float(r[2]), float(r[3]), float(r[4]), float(r[5]))
            previous = opened
        self.oscillator = oscillator
        self.last_open_ms = previous
        self._publish(previous + MINUTE_MS, green)

    def _load_history(self):
        now_ms = int(time.time() * 1000)
        # Exclude the unfinished candle even if it changes during the request.
        query = urlencode({"symbol": self.symbol.upper(), "interval": "1m",
                           "limit": HISTORY_CANDLES,
                           "endTime": now_ms // MINUTE_MS * MINUTE_MS - 1})
        with urlopen(REST_URL + "?" + query, timeout=8) as response:
            rows = json.load(response)
        if not isinstance(rows, list):
            raise ValueError("unexpected Binance Phoenix history response")
        self._seed_history(rows, now_ms)

    def _handle_message(self, raw):
        message = json.loads(raw)
        message = message.get("data", message)
        if "code" in message:
            raise ValueError(f"Binance Phoenix stream error: {message}")
        candle = message.get("k", {})
        if (message.get("s", "").lower() != self.symbol
                or candle.get("i") != "1m" or candle.get("x") is not True):
            return False  # Unfinished candles never change the permission.
        opened = int(candle["t"])
        if self.last_open_ms is not None and opened <= self.last_open_ms:
            return False  # Buffered/duplicate closed candles are already in history.
        if (opened % MINUTE_MS or int(candle["T"]) != opened + MINUTE_MS - 1
                or opened + MINUTE_MS > time.time() * 1000
                or self.last_open_ms is None or opened != self.last_open_ms + MINUTE_MS):
            self._permission = EntryPermission()
            raise ValueError("missing/future Phoenix closed candle; resync required")
        green = self.oscillator.update(float(candle["h"]), float(candle["l"]),
                                       float(candle["c"]), float(candle["v"]))
        self.last_open_ms = opened
        self._publish(opened + MINUTE_MS, green)
        return True

    def start(self):
        self._thread = threading.Thread(target=self._run, daemon=True,
                                        name=f"phoenix-{self.symbol}")
        self._thread.start()

    def stop(self):
        self._stop.set()
        self._permission = EntryPermission()
        if self._thread is not None:
            self._thread.join(timeout=2)

    def _run(self):
        asyncio.run(self._listen_forever())

    async def _listen_forever(self):
        while not self._stop.is_set():
            try:
                async with websockets.connect(
                        f"{WS_BASE}/{self.symbol}@kline_1m", open_timeout=10,
                        close_timeout=1) as ws:
                    # Subscribe first, then seed: closed candles arriving during
                    # REST warmup remain buffered, so no close is silently lost.
                    self._load_history()
                    while not self._stop.is_set():
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=1)
                            self._handle_message(raw)
                        except asyncio.TimeoutError:
                            pass
                        state = self._permission
                        if (state.valid_until_ms is not None
                                and time.time() * 1000 >= state.valid_until_ms + 2000):
                            raise ValueError("Phoenix closed-candle feed stale; resync required")
            except Exception as exc:
                self._permission = EntryPermission()
                if not self._stop.is_set():
                    self.logger.warning("[%s] Phoenix entry feed unavailable: %s; retry in 3s",
                                        self.market_name, exc)
                    # Stay interruptible without starting an extra executor
                    # thread just to wait for a reconnect.
                    for _ in range(30):
                        if self._stop.is_set():
                            break
                        await asyncio.sleep(0.1)
        self._permission = EntryPermission()
