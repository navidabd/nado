"""
binance_whisper.py - NEW, not part of the original Rust source, and
not the same thing as the old Binance-fed fair value this project used
earlier.

WHY THIS EXISTS: fair_value.py's EMA is fed entirely from Decibel's
own best_bid/best_ask (see main.py) - correctly self-referential, so
it doesn't inherit the persistent, non-reverting structural basis
between Decibel and Binance that used to bias the whole strategy onto
one side (real session data: ZEC's edge sat negative essentially the
whole session under the old design - a static offset, not real
lead-lag signal). But Decibel's own book was independently measured
(test_depth_latency.py) updating with ~780ms median staleness - by the
time a real price move shows up in Decibel's own data, it's already
the better part of a second old. A markout analysis on a real session
confirmed the real cost of this directly: entries showed NEGATIVE
markout at every horizon tested, including immediately (0.1s), and
69% of individual fills were already underwater within the first
100ms - the signature of consistently trading against faster/informed
flow because our own fair value hadn't caught up yet.

THE FIX: don't reintroduce Binance's absolute price level (that's
what caused the original bias problem) - use only the CHANGE in
Binance's own price over a short recent window. Since this is a
difference of two quantities both measured on Binance, any structural
cross-venue offset cancels out - it never enters this calculation at
all. What's left is a measure of "how much has the real market moved
very recently," which should predict the same move about to show up
in Decibel's own (slower) book - closing that gap is what should
reduce the adverse-selection pattern the markout data showed.

HOW: two EMAs of Binance's own mid price at different speeds - same
computation style fair_value.py already uses (proven cheap: this
project already runs several of these every cycle at a measured 6ms
median decision cadence, so one more costs nothing meaningful). The
difference (fast - slow) is the "whisper" - a raw price delta, added
directly onto Decibel's own fair value (both fair_bid and fair_ask,
same shift, since it's a directional move in the general price level,
not a spread change). Decibel's own EMA (fair_value.py /
EmaFairValue) is left completely untouched by this - the whisper is
computed and applied separately, in main.py, so "pure Decibel fair
value" and "whisper-adjusted fair value" both stay independently
inspectable.

Optional by design: if Binance data isn't available or is stale for a
cycle, main.py simply skips applying the whisper that cycle (falls
back to pure Decibel fair value) rather than blocking the decision -
Binance is an enhancement here, never a hard dependency, matching the
project's current design principle.
"""

import math


class BinanceWhisper:
    def __init__(self, fast_halflife_sec: float, slow_halflife_sec: float):
        """fast_halflife_sec: how quickly the "current" reading reacts
        to new Binance ticks - short, so it tracks the real-time price
        closely (see config.BINANCE_WHISPER_FAST_HALFLIFE_SEC).
        slow_halflife_sec: the "recent baseline" the fast reading is
        compared against - meaningfully longer, so the difference
        between the two captures genuine recent movement, not just
        tick-to-tick noise (see config.BINANCE_WHISPER_SLOW_HALFLIFE_SEC).
        """
        self.fast_halflife = fast_halflife_sec
        self.slow_halflife = slow_halflife_sec
        self._fast_ema = None
        self._slow_ema = None
        self._last_update_ts = None

    def update(self, binance_best_bid: float, binance_best_ask: float, timestamp: float) -> float:
        """Feeds one new Binance top-of-book observation. Returns the
        current whisper value - a raw price delta, in the same units
        as the asset's price - to be added directly onto Decibel's own
        fair_bid/fair_ask (both sides, same shift)."""
        mid = (binance_best_bid + binance_best_ask) / 2.0
        if self._last_update_ts is None:
            # Seed both EMAs at the live price exactly, so the whisper
            # starts at exactly 0.0 (no phantom "movement" from before
            # we had any data) - same seeding principle fair_value.py
            # already uses for its own EMAs.
            self._fast_ema = mid
            self._slow_ema = mid
        else:
            dt = max(timestamp - self._last_update_ts, 0.0)
            fast_alpha = 1.0 - math.exp(-math.log(2) * dt / self.fast_halflife)
            slow_alpha = 1.0 - math.exp(-math.log(2) * dt / self.slow_halflife)
            self._fast_ema = mid * fast_alpha + self._fast_ema * (1.0 - fast_alpha)
            self._slow_ema = mid * slow_alpha + self._slow_ema * (1.0 - slow_alpha)
        self._last_update_ts = timestamp
        return self._fast_ema - self._slow_ema

    @property
    def ready(self) -> bool:
        return self._last_update_ts is not None