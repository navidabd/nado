"""Offline Phoenix math/feed/entry gating tests; no venue calls or log writes."""

import asyncio
import io
import json
import logging
import math
import unittest
from unittest.mock import AsyncMock, Mock, patch

import phoenix_filter as phx
import test_d_strategy as fixtures


def history(count=150, start=0):
    rows = []
    for i in range(count):
        opened = start + i * phx.MINUTE_MS
        p = .0035 + .00008 * math.sin(i * .37) + .000015 * math.sin(i * 1.11)
        rows.append([opened, str(p), str(p + .000002), str(p - .000002),
                     str(p), str(10000 + i * 7), opened + phx.MINUTE_MS - 1])
    return rows


def closed_message(row, symbol="PUMPUSDT", finished=True):
    return json.dumps({"s": symbol, "k": {"t": row[0], "T": row[6], "i": "1m",
                                           "h": row[2], "l": row[3], "c": row[4],
                                           "v": row[5], "x": finished}})


def batch_reference(rows):
    """Independent batch translation of Pine wt1, used after warmup."""
    def average(xs, alpha, length=1):
        p = None
        seed = []
        out = []
        for v in xs:
            if v is not None:
                if p is None:
                    seed.append(v)
                    if len(seed) == length:
                        p = sum(seed) / length
                else:
                    p = alpha * v + (1 - alpha) * p
            out.append(p)
        return out
    src = [(float(r[2]) + float(r[3]) + float(r[4])) / 3 for r in rows]
    inner = average(src, 2 / 10)
    deviation = [s - e for s, e in zip(src, inner)]
    denom = average(list(map(abs, deviation)), 2 / 10)
    tci = average([v / (.025 * d) if d else None for v, d in zip(deviation, denom)], 2 / 7)
    change = [None] + [src[i] - src[i - 1] for i in range(1, len(src))]
    up = average([max(v, 0) if v is not None else None for v in change], 1 / 3, 3)
    down = average([max(-v, 0) if v is not None else None for v in change], 1 / 3, 3)
    out = []
    for i in range(len(rows)):
        if i < 3:
            out.append(None)
            continue
        positive = sum(float(rows[j][5]) * src[j] for j in range(i - 2, i + 1) if change[j] > 0)
        negative = sum(float(rows[j][5]) * src[j] for j in range(i - 2, i + 1) if change[j] < 0)
        if positive + negative == 0 or up[i] + down[i] == 0 or tci[i] is None:
            out.append(None)
        else:
            out.append((tci[i] + 50 + 100 * positive / (positive + negative)
                        + 100 * up[i] / (up[i] + down[i])) / 3)
    return out


class PhoenixMathTests(unittest.TestCase):
    def test_incremental_green_matches_independent_batch(self):
        rows = history(1000)
        model = phx.PhoenixGreen()
        actual = [model.update(float(r[2]), float(r[3]), float(r[4]), float(r[5])) for r in rows]
        for a, b in zip(actual[100:], batch_reference(rows)[100:]):
            self.assertAlmostEqual(a, b, places=11)

    def test_constant_source_is_unavailable_not_an_entry(self):
        model = phx.PhoenixGreen()
        for _ in range(120):
            self.assertIsNone(model.update(.0035, .0035, .0035, 1000))

    def test_monotonic_up_down_money_flow_and_rsi(self):
        for side in (1, -1):
            model = phx.PhoenixGreen()
            for i in range(100):
                p = .004 + side * i * .000001
                value = model.update(p, p, p, 1000)
            self.assertGreater(value, 80) if side == 1 else self.assertLess(value, 20)

    def test_bad_prices_and_volume_rejected(self):
        for args in [(1, 0, .5, 1), (1, .5, 2, 1), (1, .5, .75, -1),
                     (float("nan"), .5, .75, 1), (1, .5, .75, float("inf"))]:
            with self.subTest(args=args), self.assertRaises(ValueError):
                phx.PhoenixGreen().update(*args)


class PhoenixFeedTests(unittest.TestCase):
    def setUp(self):
        self.logger = Mock()
        self.event = Mock()
        self.filter = phx.PhoenixEntryFilter("PUMP/USD", "pumpusdt", self.logger, self.event)

    def test_thresholds_strict_and_none_between(self):
        for value, side in [(19.99, 1), (20, 0), (50, 0), (80, 0), (80.01, -1),
                            (None, 0), (float("nan"), 0)]:
            self.filter._publish(60_000, value)
            self.assertEqual(self.filter.snapshot(now=61).side, side)

    def test_permission_for_next_one_minute_only(self):
        self.filter._publish(60_000, 10)
        self.assertEqual(self.filter.snapshot(now=59.999).side, 0)
        self.assertEqual(self.filter.snapshot(now=60).side, 1)
        self.assertEqual(self.filter.snapshot(now=119.999).side, 1)
        self.assertEqual(self.filter.snapshot(now=120).side, 0)
        self.assertEqual(self.filter.snapshot(now=180).side, 0)

    def test_read_never_calls_network_or_calculates(self):
        self.filter._publish(60_000, 10)
        with patch.object(phx, "urlopen", side_effect=AssertionError("network")), \
                patch.object(self.filter.oscillator, "update", side_effect=AssertionError("math")):
            self.assertEqual(self.filter.snapshot(now=70).side, 1)

    def test_unfinished_candle_ignored_during_history_seed(self):
        rows = history()
        self.filter._seed_history(rows, 149 * 60_000 + 10_000)
        self.assertEqual(self.filter.last_open_ms, rows[-2][0])
        self.assertEqual(self.filter.snapshot(now=149 * 60 + 10).candle_close_ms, 149 * 60_000)

    def test_next_close_updates_once_and_wakes_cycle(self):
        rows = history(151)
        self.filter._seed_history(rows[:150], 150 * 60_000)
        self.logger.reset_mock()
        self.event.reset_mock()
        with patch.object(phx.time, "time", return_value=151 * 60):
            self.assertTrue(self.filter._handle_message(closed_message(rows[-1])))
            state = self.filter.snapshot()
            self.assertFalse(self.filter._handle_message(closed_message(rows[-1])))
            self.assertEqual(state.candle_close_ms, 151 * 60_000)
            self.assertEqual(state.valid_until_ms, 152 * 60_000)
        self.logger.info.assert_called_once()
        self.event.set.assert_called_once()

    def test_forming_other_symbol_other_interval_leave_permission_unchanged(self):
        self.filter._publish(60_000, 10)
        state = self.filter._permission
        row = history(2)[-1]
        for raw in [closed_message(row, finished=False), closed_message(row, symbol="BTCUSDT"),
                    closed_message(row).replace('"1m"', '"5m"')]:
            self.assertFalse(self.filter._handle_message(raw))
            self.assertIs(self.filter._permission, state)

    def test_history_gap_and_insufficient_history_fail_closed(self):
        rows = history()
        for sample in [rows[:20], rows[:80] + rows[81:]]:
            with self.assertRaises(ValueError):
                self.filter._seed_history(sample, 151 * 60_000)
            self.assertEqual(self.filter.snapshot(now=150 * 60).side, 0)

    def test_stream_gap_clears_permission_and_requires_resync(self):
        rows = history(152)
        self.filter._seed_history(rows[:150], 150 * 60_000)
        with patch.object(phx.time, "time", return_value=152 * 60):
            with self.assertRaises(ValueError):
                self.filter._handle_message(closed_message(rows[-1]))
        self.assertEqual(self.filter._permission.side, 0)

    def test_future_closed_message_never_published(self):
        rows = history(151)
        self.filter._seed_history(rows[:150], 150 * 60_000)
        with patch.object(phx.time, "time", return_value=150 * 60 + 10):
            with self.assertRaises(ValueError):
                self.filter._handle_message(closed_message(rows[-1]))
        self.assertEqual(self.filter._permission.side, 0)

    def test_history_request_is_one_public_get_excluding_current_candle(self):
        rows = history()
        response = Mock()
        response.__enter__ = Mock(return_value=response)
        response.__exit__ = Mock(return_value=False)
        response.read.return_value = json.dumps(rows).encode()
        with patch.object(phx.time, "time", return_value=150 * 60 + 10), \
                patch.object(phx, "urlopen", return_value=response) as get:
            self.filter._load_history()
        url = get.call_args.args[0]
        self.assertIn("symbol=PUMPUSDT", url)
        self.assertIn("interval=1m", url)
        self.assertIn("limit=1000", url)
        self.assertIn("endTime=8999999", url)
        get.assert_called_once()

    def test_disconnect_blocks_entries_without_affecting_other_threads(self):
        self.filter._publish(60_000, 10)
        context = AsyncMock()
        context.__aenter__.side_effect = OSError("offline")
        async def retry_stop(timeout):
            self.filter._stop.set()
        with patch.object(phx.websockets, "connect", return_value=context), \
                patch.object(phx.asyncio, "sleep", side_effect=retry_stop):
            asyncio.run(self.filter._listen_forever())
        self.assertEqual(self.filter.snapshot(now=70).side, 0)
        self.logger.warning.assert_called_once()


class PhoenixExecutionTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.DStrategyTests()
        self.env.setUp()
        self.env.config.PHOENIX_ENTRY_FILTER_ENABLED = True
        self.filter = phx.PhoenixEntryFilter("PUMP/USD", "pumpusdt", Mock())
        self.env.market.phoenix_entry_filter = self.filter

    def permit(self, green):
        self.filter._publish(960_000, green)
        with patch.object(phx.time, "time", return_value=1000):
            self.env.fire()

    def test_live_config_enables_filter_and_configured_stop_cooldown(self):
        cfg = fixtures.load_definitions()["config"]
        self.assertTrue(cfg.PHOENIX_ENTRY_FILTER_ENABLED)
        self.assertEqual((cfg.PHOENIX_GREEN_BUY_BELOW, cfg.PHOENIX_GREEN_SELL_ABOVE), (20, 80))
        self.assertEqual((cfg.PHOENIX_MASTER, cfg.PHOENIX_TIME1, cfg.PHOENIX_TIME2), (9, 6, 3))
        self.assertTrue(math.isfinite(cfg.STOP_LOSS_COOLDOWN_SEC))
        self.assertGreaterEqual(cfg.STOP_LOSS_COOLDOWN_SEC, 0)
        self.assertEqual(cfg.TAKER_COOLDOWN_SEC, 5)

    def test_allowed_buy_sends_original_order_immediately_without_sleep(self):
        self.permit(10)
        self.env.client.place_ioc_order.assert_called_once()
        self.env.ns["time"].sleep.assert_not_called()
        self.assertEqual(self.env.market.last_taker_fire_time, 1000)

    def test_allowed_sell_sends_original_sell(self):
        self.filter._publish(960_000, 90)
        with patch.object(phx.time, "time", return_value=1000):
            self.env.fire(fair_bid=.003549, fair_ask=.003550)
        self.env.client.place_ioc_order.assert_called_once()
        self.assertFalse(self.env.client.place_ioc_order.call_args.args[3])

    def test_neutral_wrong_side_missing_and_expired_do_not_reserve_or_consume_cooldown(self):
        for green in (50, 90, None):
            self.setUp()
            self.permit(green)
            self.env.client.place_ioc_order.assert_not_called()
            self.assertEqual(self.env.market.last_taker_fire_time, 0)
            self.assertIsNone(self.env.market.entry_pending_until)
        for entry_filter in (None, self.filter):
            self.env.market.phoenix_entry_filter = entry_filter
            with patch.object(phx.time, "time", return_value=2000):
                self.env.fire()
            self.env.client.place_ioc_order.assert_not_called()

    def test_rejections_logged_sampled_and_permission_can_allow_later_signal(self):
        self.permit(90)
        self.permit(90)
        messages = [c.args[0] for c in self.env.ns["logger"].info.call_args_list]
        self.assertEqual(sum("PHOENIX_ENTRY_REJECT" in x for x in messages), 1)
        self.assertIn("permission=SELL", messages[0])
        self.permit(10)
        self.env.client.place_ioc_order.assert_called_once()
        self.assertIsNotNone(self.env.market.entry_pending_until)

    def test_allowed_and_skipped_decisions_reach_info_level_console(self):
        output = io.StringIO()
        handler = logging.StreamHandler(output)
        handler.setLevel(logging.INFO)
        console = logging.Logger("offline_phoenix_console", level=logging.DEBUG)
        console.addHandler(handler)
        self.env.ns["logger"] = console
        self.permit(90)
        self.permit(10)
        visible = output.getvalue()
        self.assertIn("PHOENIX_ENTRY_REJECT decision=SKIPPED side=BUY", visible)
        self.assertIn("permission=SELL green=90", visible)
        self.assertIn("PHOENIX_ENTRY_ALLOW decision=ALLOWED_BY_FILTER side=BUY", visible)
        self.assertIn("green=10", visible)
        self.assertIn("not a fill confirmation", visible)
        self.assertNotIn("PHOENIX_ENTRY_ORDER", visible)  # Digest trace stays file-only.
        self.env.client.place_ioc_order.assert_called_once()

    def test_allow_decision_is_visible_even_if_exchange_rejects_ioc(self):
        observed = []
        self.env.ns["logger"].info.side_effect = lambda text: observed.append(text)
        def reject(*args, **kwargs):
            self.assertTrue(any("decision=ALLOWED_BY_FILTER" in text for text in observed))
            raise RuntimeError(json.dumps(self.env.no_cross_response()))
        self.env.client.place_ioc_order.side_effect = reject
        self.permit(10)
        self.assertTrue(any("IOC did not cross (2056)" in text for text in observed))
        self.assertFalse(self.env.ns["_shutdown_requested"])

    def test_permission_never_adds_or_reverses_open_trade(self):
        self.env.enter()
        self.permit(10)
        self.env.client.place_ioc_order.assert_not_called()

    def test_no_permission_does_not_block_fixed_reduce_only_tp(self):
        self.env.enter()
        self.env.cycle()
        self.env.client.place_order.assert_called_once()
        self.assertTrue(self.env.client.place_order.call_args.kwargs["reduce_only"])
        self.env.client.place_ioc_order.assert_not_called()

    def test_no_permission_does_not_block_sl_or_profitable_trailing_stop(self):
        self.env.enter()
        self.env.listener.get_best_bid_ask.return_value = (.003588, .003589)
        self.assertIsNotNone(self.env.ns["_triggered_stop_loss"]([self.env.market], self.env.listener))
        self.env.listener.get_best_bid_ask.return_value = (.003636, .003637)
        self.assertIsNone(self.env.ns["_triggered_stop_loss"]([self.env.market], self.env.listener))
        self.env.listener.get_best_bid_ask.return_value = (.003607, .003608)
        self.assertIsNotNone(self.env.ns["_triggered_stop_loss"]([self.env.market], self.env.listener))


if __name__ == "__main__":
    unittest.main()
