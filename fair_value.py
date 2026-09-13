"""
EMA-based fair value generator - faithful port of the original Rust
EmaGenerator (crates/trader/pricing/src/fair_value.rs).

Correction from an earlier version of this file: the original does NOT
simply average its EMA terms equally. Each term has its own
(bid_weight, ask_weight), and fair_bid/fair_ask are a weighted
combination normalized by the sum of the ABSOLUTE weights - matching
Rust's real EmaGenerator.generate() exactly:

    fair_bid = sum(bid_weight_i * bid_ema_i) / sum(|bid_weight_i|)
    fair_ask = sum(ask_weight_i * ask_ema_i) / sum(|ask_weight_i|)

An earlier version of this file used a plain, equally-weighted average
across terms instead, which does NOT match the real production config
(apps/mm-prod/trading.json in the original repo): half-life 1s carries
weight 0.50, 10s carries 0.33, 60s carries only 0.17. Equal-weighting
those three terms instead nearly doubles the true influence of the
60-second (slowest, laggiest) term relative to what the original
design intended, and cuts the 1-second term's influence by a third -
confirmed directly against real trading data as a meaningful
contributor to fair value lagging genuine price moves more than
intended during sustained trends.

Per term, on every new (best_bid, best_ask) observation:
    alpha = 1 - exp(-ln(2) * dt / half_life)
    bid_ema = best_bid * alpha + bid_ema * (1 - alpha)
    ask_ema = best_ask * alpha + ask_ema * (1 - alpha)

If the model ever produces fair_bid > fair_ask, both collapse to their
midpoint - the same safety clamp the original uses.

Verified in this pass against crates/trader/pricing/src/fair_value.rs
directly (not from memory) - formula, weight normalization, and the
crossed-book clamp all confirmed to match exactly. No changes made.
"""

import math


class EmaFairValue:
    def __init__(self, terms):
        """terms: list of (half_life_sec, bid_weight, ask_weight)
        tuples - see config.EMA_TERMS for the real values."""
        self.terms = list(terms)
        self._bid_emas = [None] * len(self.terms)
        self._ask_emas = [None] * len(self.terms)
        self._last_update_ts = None
        self.fair_bid = None
        self.fair_ask = None

    def update(self, best_bid: float, best_ask: float, timestamp: float):
        """Feeds one new (best_bid, best_ask) observation. Returns
        (fair_bid, fair_ask)."""
        if self._last_update_ts is None:
            # Seed every term at the live bid/ask exactly, so fair
            # value starts equal to the live book rather than biased
            # toward zero.
            self._bid_emas = [best_bid] * len(self.terms)
            self._ask_emas = [best_ask] * len(self.terms)
        else:
            dt = max(timestamp - self._last_update_ts, 0.0)
            for i, (half_life, _, _) in enumerate(self.terms):
                alpha = 1.0 - math.exp(-math.log(2) * dt / half_life)
                self._bid_emas[i] = best_bid * alpha + self._bid_emas[i] * (1.0 - alpha)
                self._ask_emas[i] = best_ask * alpha + self._ask_emas[i] * (1.0 - alpha)
        self._last_update_ts = timestamp

        bid_num = sum(w * ema for (_, w, _), ema in zip(self.terms, self._bid_emas))
        bid_den = sum(abs(w) for (_, w, _) in self.terms)
        ask_num = sum(w * ema for (_, _, w), ema in zip(self.terms, self._ask_emas))
        ask_den = sum(abs(w) for (_, _, w) in self.terms)

        fair_bid = bid_num / bid_den if bid_den > 0 else best_bid
        fair_ask = ask_num / ask_den if ask_den > 0 else best_ask

        # Safety clamp: a crossed fair book collapses to the midpoint,
        # same as the original.
        if fair_bid > fair_ask:
            mid = (fair_bid + fair_ask) * 0.5
            fair_bid = mid
            fair_ask = mid

        self.fair_bid = fair_bid
        self.fair_ask = fair_ask
        return fair_bid, fair_ask

    @property
    def fair_mid(self) -> float:
        if self.fair_bid is None or self.fair_ask is None:
            raise RuntimeError("EmaFairValue.fair_mid read before any update()")
        return (self.fair_bid + self.fair_ask) / 2.0

    @property
    def ready(self) -> bool:
        return self._last_update_ts is not None