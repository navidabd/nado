"""Offline D execution regressions: no SDK, network, credentials or log writes."""

import ast
import json
import math
from pathlib import Path
import threading
from types import ModuleType, SimpleNamespace
import unittest
from unittest.mock import Mock, patch


ROOT = Path(__file__).parent


def load_definitions():
    config = ModuleType("config")
    for node in ast.parse((ROOT / "config.py").read_text()).body:
        if isinstance(node, ast.Assign):
            try:
                value = ast.literal_eval(node.value)
            except (ValueError, TypeError):
                continue
            for target in node.targets:
                if isinstance(target, ast.Name):
                    setattr(config, target.id, value)
    strategy = ModuleType("strategy")
    taker = ModuleType("taker")
    with patch.dict("sys.modules", {"config": config, "strategy": strategy, "taker": taker}):
        for name, module in (("strategy", strategy), ("taker", taker)):
            path = ROOT / (name + ".py")
            exec(compile(path.read_text(), str(path), "exec"), module.__dict__)
    tree = ast.parse((ROOT / "main.py").read_text())
    definitions = [n for n in tree.body
                   if isinstance(n, (ast.ClassDef, ast.FunctionDef)) and n.name != "main"]
    clock = SimpleNamespace(time=Mock(return_value=1000.0),
                            monotonic=Mock(return_value=1000.0), sleep=Mock())
    namespace = {
        "config": config, "strategy": strategy, "taker": taker,
        "threading": threading, "json": json, "math": math, "time": clock, "client": Mock(), "logger": Mock(),
        "NadoListener": object, "BinanceListener": object,
        "bbo_recorder": Mock(), "_bbo_log_error_last_time": 0.0,
        "_shutdown_requested": False, "_shutdown_reason": None,
        "_stop_loss_active": False, "_stop_loss_cooldown_until": 0.0,
        "_rate_limit_until": 0.0, "_rate_limit_lock": threading.Lock(),
    }
    exec(compile(ast.fix_missing_locations(ast.Module(body=definitions, type_ignores=[])),
                 str(ROOT / "main.py"), "exec"), namespace)
    return namespace


class DStrategyTests(unittest.TestCase):
    def setUp(self):
        self.ns = load_definitions()
        self.config = self.ns["config"]
        # Existing execution regressions isolate the entry strategy. Phoenix
        # gating is enabled and tested separately in test_phoenix_filter.py.
        self.config.PHOENIX_ENTRY_FILTER_ENABLED = False
        self.client = self.ns["client"]
        self.strategy = self.ns["strategy"]
        self.client.get_entry_first_fill_price.return_value = None
        self.market = m = self.ns["MarketState"].__new__(self.ns["MarketState"])
        m.name = "PUMP/USD"
        m.product_id = 30
        m.position = {"size": 0.0, "entry_price": None}
        m.local_position_delta = 0.0
        m.local_entry_price = None
        m.stop_loss_entry_price = None
        m.stop_loss_side = 0
        m.stop_loss_peak_bps = 0.0
        m.stop_loss_trailing_active = False
        m.entry_pending_until = None
        m.entry_pending_side = 0
        m.entry_anchor_retry_at = None
        m.entry_order_digest = None
        m.entry_order_side = 0
        m.entry_position_seen = False
        m.entry_recovery_attempted = False
        m.position_snapshot_barrier = 0.0
        m.last_position_refresh_time = 1000.0
        m.position_refresh_version = 1
        m.required_position_refresh_version = 1
        m._position_lock = threading.Lock()
        m.last_taker_fire_time = 0.0
        m.bid_resting = self.ns["Resting"]()
        m.ask_resting = self.ns["Resting"]()
        m.tick_size_human = 0.000001
        m.lot_size_human = 100.0
        m.price_increment_x18 = 10**12
        m.size_increment_x18 = 100 * 10**18
        m.price_decimals = 6
        m.min_notional_usd = 100.0
        m.max_notional_usd = self.config.MARKET_MAX_NOTIONAL_USD[m.name]
        m.taker_min_notional_usd = self.config.TAKER_MIN_NOTIONAL_USD
        m.taker_max_notional_usd = self.config.MARKET_TAKER_MAX_NOTIONAL_USD[m.name]
        m.kill_switch = SimpleNamespace(is_latched=False, report_action_failure=Mock())
        m.equity = None
        m.fair_value = SimpleNamespace(fair_bid=0.00365, fair_ask=0.003651, update=Mock())
        m.binance_whisper = SimpleNamespace(update=Mock(return_value=0.0))
        m.last_bias = "Neutral"
        m.last_debug_log_time = 0.0
        m.last_logged_edge_regime = None
        m.last_cooldown_signal_side = None
        m.phoenix_entry_filter = None
        m.last_phoenix_rejection = None
        m.last_phoenix_rejection_log_time = 0.0
        self.listener = SimpleNamespace(
            get_best_bid_ask=Mock(return_value=(0.003600, 0.003601)),
            get_depth=Mock(return_value=([(0.003600, 100000)], [(0.003601, 100000)])))
        def bbo_snapshot(product_id):
            prices = self.listener.get_best_bid_ask(product_id)
            return (*prices, None, None) if prices is not None else None
        self.listener.get_best_bid_ask_snapshot = Mock(side_effect=bbo_snapshot)
        self.binance = SimpleNamespace(get_best_bid_ask=Mock(return_value=None))
        for method in (self.client.place_order, self.client.cancel_and_place,
                       self.client.place_ioc_order):
            method.return_value = {"data": {"digest": "test-digest"}}

    def poll(self, size, started=1000.0):
        self.market.refresh_position_and_equity(
            {"size": size, "entry_price": None}, None, refresh_started_at=started)

    def fill(self, size, price):
        """Simulate a fill AND its separate authoritative account update."""
        m = self.market
        previous = m.projected_position()
        new_size = previous + size
        first = abs(previous) < 1e-9
        if first:
            m.entry_order_digest = "fixture-entry"
            m.entry_order_side = 1 if size > 0 else -1
        digest = m.entry_order_digest if first or previous * size > 0 else "fixture-exit"
        m.apply_fill(size, price, digest, first_fill=first)
        self.poll(new_size, started=self.ns["time"].monotonic())

    def entry_notification(self, size=6200, price=0.0036):
        return self.market.apply_fill(
            size, price, self.market.entry_order_digest, first_fill=True)

    def enter(self, size=10000, price=0.003600):
        if abs(self.market.projected_position()) < 1e-9:
            self.fill(size, price)
        else:
            self.entry_notification(size, price)

    def fire(self, projected=None, fair_bid=0.00365, fair_ask=0.003651):
        return self.ns["maybe_fire_taker"](
            self.market, fair_bid, fair_ask, 0.003600, 0.003601, self.listener,
            self.market.projected_position() if projected is None else projected)

    def cycle(self):
        return self.ns["run_one_cycle_submit"](self.market, self.listener, self.binance)

    def tp(self):
        return self.ns["fixed_take_profit_order"](self.market)

    def test_config_is_d_and_current_sizing_is_preserved(self):
        self.assertEqual(self.config.STOP_LOSS_BPS, 30)
        self.assertEqual(self.config.TRAILING_ACTIVATION_BPS, 100)
        self.assertEqual(self.config.TRAILING_PROFIT_LOCK_RATIO, 0.20)
        self.assertEqual(self.config.TAKE_PROFIT_BPS, 200)
        self.assertEqual(self.config.TAKER_MIN_NOTIONAL_USD, 20)
        self.assertEqual(self.config.MARKET_TAKER_MAX_NOTIONAL_USD["PUMP/USD"], 25)
        self.assertEqual(self.config.MARKET_MAX_NOTIONAL_USD["PUMP/USD"], 25)
        self.assertEqual(self.config.TAKER_REQUIRED_EDGE_BPS, 9)
        self.assertEqual(self.config.TAKER_EXTRA_SLIPPAGE_TICKS, 2)
        self.assertEqual(self.config.STOP_LOSS_CLOSE_SLIPPAGE_BPS, 100)
        self.assertEqual(self.config.STOP_LOSS_CLOSE_MAX_SLIPPAGE_BPS, 500)
        self.assertEqual(self.config.SHUTDOWN_CLOSE_SLIPPAGE_BPS, 50)
        self.assertTrue(math.isfinite(self.config.STOP_LOSS_COOLDOWN_SEC))
        self.assertGreaterEqual(self.config.STOP_LOSS_COOLDOWN_SEC, 0)
        self.assertFalse(self.config.MAKER_ENTRY_ENABLED)
        self.assertTrue(self.config.TAKER_ENABLED)
        self.assertFalse(hasattr(self.config, "BP25_ENTRY_FILTER_ENABLED"))
        self.assertFalse(hasattr(self.config, "TAKER_ENTRY_DELAY_SEC"))
        self.assertFalse(hasattr(self.config, "REDUCE_ONLY_PRICE_IMPROVEMENT_BPS"))

    def test_cooldown_runs_ema_whisper_and_logs_rejected_taker_without_orders(self):
        self.ns["_stop_loss_active"] = True
        self.ns["_stop_loss_cooldown_until"] = 1300
        self.binance.get_best_bid_ask.return_value = (0.0036, 0.003601)
        self.cycle()
        self.market.fair_value.update.assert_called_once_with(0.0036, 0.003601, 1000)
        self.market.binance_whisper.update.assert_called_once()
        self.ns["bbo_recorder"].record.assert_called_once_with(
            30, (0.0036, 0.003601), 1000, "C",
            exchange_timestamp_ns=None, received_timestamp_ns=None)
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        self.assertTrue(any("execution=COOLDOWN" in line for line in messages))
        self.assertTrue(any("COOLDOWN_SIGNAL side=BUY" in line and
                            "reason=stop_loss_cooldown" in line for line in messages))
        self.assertEqual(self.client.mock_calls, [])
        self.assertIsNone(self.market.entry_pending_until)
        self.assertEqual(self.market.last_taker_fire_time, 0)
        self.assertEqual(self.market.position_refresh_version, 1)

    def test_cooldown_continues_calculating_each_cycle_with_throttled_signal_logs(self):
        self.ns["_stop_loss_active"] = True
        self.ns["_stop_loss_cooldown_until"] = 1300
        decide = self.ns["taker"].decide_taker
        self.ns["taker"].decide_taker = Mock(wraps=decide)
        for timestamp in (1000, 1000.1, 1000.2, 1001):
            self.ns["time"].time.return_value = timestamp
            self.cycle()
        self.assertEqual(self.market.fair_value.update.call_count, 4)
        self.assertEqual(self.ns["taker"].decide_taker.call_count, 4)
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        self.assertEqual(sum("COOLDOWN_SIGNAL" in line for line in messages), 2)
        self.assertEqual(self.client.mock_calls, [])

    def test_cooldown_logs_short_candidate_with_original_size_and_limit(self):
        self.ns["_stop_loss_active"] = True
        self.market.fair_value.fair_bid = 0.00355
        self.market.fair_value.fair_ask = 0.003551
        self.cycle()
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        self.assertTrue(any("COOLDOWN_SIGNAL side=SELL" in line for line in messages))
        self.assertEqual(self.client.mock_calls, [])

    def test_brief_cooldown_signal_and_its_end_are_logged_between_snapshots(self):
        self.ns["_stop_loss_active"] = True
        self.market.fair_value.fair_bid = 0.0036
        self.market.fair_value.fair_ask = 0.003601
        self.cycle()
        # Hold the maker regime constant so only the taker event triggers a log.
        decide = self.strategy.decide
        self.strategy.decide = Mock(wraps=decide)
        neutral = decide(
            fair_bid=0.0036, fair_ask=0.003601, venue_price=0.0036005,
            position=0, entry_price=None, max_notional_usd=60, last_bias="Neutral",
            lot_size=100, min_size=100 / 0.0036005, pending_entry_size=0)
        self.strategy.decide.return_value = neutral
        self.ns["time"].time.return_value = 1000.1
        self.market.fair_value.fair_bid = 0.00365
        self.market.fair_value.fair_ask = 0.003651
        self.cycle()
        self.ns["time"].time.return_value = 1000.2
        self.market.fair_value.fair_bid = 0.0036
        self.market.fair_value.fair_ask = 0.003601
        self.cycle()
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        signals = [line for line in messages if "COOLDOWN_SIGNAL" in line]
        self.assertEqual(len(signals), 3)
        self.assertIn("side=BUY", signals[1])
        self.assertIn("timestamp_ms=1000100", signals[1])
        self.assertIn("candidate=NONE", signals[2])
        self.assertEqual(self.client.mock_calls, [])

    def test_cooldown_records_nonqualifying_signals_too(self):
        self.ns["_stop_loss_active"] = True
        self.market.fair_value.fair_bid = 0.0036
        self.market.fair_value.fair_ask = 0.003601
        self.cycle()
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        self.assertTrue(any("COOLDOWN_SIGNAL candidate=NONE" in line for line in messages))
        self.assertEqual(self.client.mock_calls, [])

    def test_cooldown_observer_preserves_other_entry_guards(self):
        self.ns["_stop_loss_active"] = True
        self.enter()
        self.cycle()
        messages = [call.args[0] for call in self.ns["logger"].debug.call_args_list]
        self.assertTrue(any("COOLDOWN_SIGNAL candidate=NONE reason=open_position" in line
                            for line in messages))
        self.assertEqual(self.client.mock_calls, [])

    def test_cooldown_missing_data_records_gap_without_cancelling_or_submitting(self):
        self.ns["_stop_loss_active"] = True
        self.market.bid_resting.digest = "old-quote"
        self.listener.get_best_bid_ask.return_value = None
        self.cycle()
        self.ns["bbo_recorder"].record.assert_called_once_with(
            30, None, 1000, "C", exchange_timestamp_ns=None, received_timestamp_ns=None)
        self.assertEqual(self.client.mock_calls, [])
        self.market.fair_value.update.assert_not_called()

    def test_non_cooldown_barrier_still_blocks_strategy_but_records_bbo(self):
        self.market.require_position_refresh()
        self.cycle()
        self.ns["bbo_recorder"].record.assert_called_once_with(
            30, (0.0036, 0.003601), 1000, "B",
            exchange_timestamp_ns=None, received_timestamp_ns=None)
        self.market.fair_value.update.assert_not_called()
        self.assertEqual(self.client.mock_calls, [])

    def test_normal_cycle_records_same_bbo_used_by_strategy_and_preserves_entry(self):
        self.cycle()
        self.ns["bbo_recorder"].record.assert_called_once_with(
            30, (0.0036, 0.003601), 1000, "N",
            exchange_timestamp_ns=None, received_timestamp_ns=None)
        self.market.fair_value.update.assert_called_once_with(0.0036, 0.003601, 1000)
        self.client.place_ioc_order.assert_called_once()

    def test_cycle_logs_timestamps_from_the_same_price_snapshot_in_all_modes(self):
        for mode in ("N", "C", "B"):
            with self.subTest(mode=mode):
                self.setUp()
                self.ns["_stop_loss_active"] = mode == "C"
                if mode == "B":
                    self.market.require_position_refresh()
                exchange_ns, received_ns = 997123456789, 999987654321
                self.listener.get_best_bid_ask_snapshot.side_effect = None
                self.listener.get_best_bid_ask_snapshot.return_value = (
                    0.0036, 0.003601, exchange_ns, received_ns)
                # A separately queried quote must not supply the log's prices.
                self.listener.get_best_bid_ask.return_value = (0.0037, 0.003701)
                self.cycle()
                self.ns["bbo_recorder"].record.assert_called_once_with(
                    30, (0.0036, 0.003601), 1000, mode,
                    exchange_timestamp_ns=exchange_ns, received_timestamp_ns=received_ns)
                if mode != "B":
                    self.market.fair_value.update.assert_called_once_with(0.0036, 0.003601, 1000)

    def test_bbo_writer_failure_does_not_stop_entry_and_error_is_throttled(self):
        self.ns["bbo_recorder"].record.side_effect = OSError("disk full")
        self.cycle()
        self.client.place_ioc_order.assert_called_once()
        self.cycle()  # pending/refresh barrier; still attempts BBO recording
        messages = [call.args[0] for call in self.ns["logger"].warning.call_args_list]
        self.assertEqual(sum("BBO log write failed" in line for line in messages), 1)
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_cooldown_wait_runs_cycles_then_verifies_flat_before_resuming(self):
        self.ns["_stop_loss_active"] = True
        self.ns["_stop_loss_cooldown_until"] = 1003
        self.listener.get_new_fills = Mock(return_value=[])
        self.listener.seed_from_rest = Mock()

        def advance(timeout):
            self.ns["time"].time.return_value += timeout
            self.ns["time"].monotonic.return_value += timeout

        self.listener.wait_for_update = Mock(side_effect=advance)
        self.client.get_position_size.return_value = 0
        self.client.get_market_price.return_value = {
            "bid_x18": int(0.0036 * 10**18), "ask_x18": int(0.003601 * 10**18)}
        self.assertTrue(self.ns["_finish_stop_loss_cooldown"](
            [self.market], self.listener, self.binance))
        self.assertEqual(self.market.fair_value.update.call_count, 3)
        self.assertEqual(self.ns["bbo_recorder"].record.call_count, 3)
        self.assertFalse(self.ns["_stop_loss_active"])
        self.client.get_position_size.assert_called_once_with(30)
        self.client.place_ioc_order.assert_not_called()
        self.client.place_order.assert_not_called()
        self.client.cancel_order.assert_not_called()

    def test_post_cooldown_nonflat_inventory_still_fails_closed(self):
        self.ns["_stop_loss_active"] = True
        self.ns["_stop_loss_cooldown_until"] = 1000
        self.listener.get_new_fills = Mock(return_value=[])
        self.client.get_position_size.return_value = 100
        self.assertFalse(self.ns["_finish_stop_loss_cooldown"](
            [self.market], self.listener, self.binance))
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertTrue(self.ns["_stop_loss_active"])
        self.client.place_ioc_order.assert_not_called()

    def test_cooldown_wait_remains_interruptible(self):
        self.ns["_stop_loss_active"] = True
        self.ns["_stop_loss_cooldown_until"] = 1300
        self.listener.wait_for_update = Mock(
            side_effect=lambda timeout: self.ns["_request_shutdown"]("test stop"))
        self.assertFalse(self.ns["_finish_stop_loss_cooldown"](
            [self.market], self.listener, self.binance))
        self.assertEqual(self.market.fair_value.update.call_count, 1)
        self.assertEqual(self.client.mock_calls, [])

    def test_long_and_short_have_fixed_full_position_tp(self):
        for size, is_buy, price in ((10000, False, 0.003672), (-10000, True, 0.003528)):
            with self.subTest(size=size):
                self.market.set_verified_flat()
                self.enter(size)
                order = self.tp()
                self.assertEqual(order.is_buy, is_buy)
                self.assertTrue(order.reduce_only)
                self.assertAlmostEqual(order.price, price)
                self.assertGreaterEqual(order.size, abs(size))
                self.assertGreaterEqual(order.size * order.price, 200.0)
                self.assertEqual(order.size % 100, 0)

    def test_tp_rounds_outward_to_valid_tick(self):
        self.enter(price=0.003601)
        self.assertAlmostEqual(self.tp().price, 0.003674)
        self.market.set_verified_flat()
        self.enter(-10000, 0.003601)
        self.assertAlmostEqual(self.tp().price, 0.003528)

    def test_tp_keeps_first_fill_anchor_after_addition_and_partial_exit(self):
        self.enter()
        original = self.tp().price
        self.fill(2000, 0.003610)
        self.poll(12000)
        self.fill(-4000, 0.003620)
        self.poll(8000)
        self.assertEqual(self.tp().price, original)

    def test_flat_has_no_tp(self):
        self.assertIsNone(self.tp())

    def test_missing_anchor_fails_closed(self):
        self.poll(10000)
        self.assertIsNone(self.tp())
        self.assertTrue(self.ns["_shutdown_requested"])
        self.client.place_order.assert_not_called()

    def test_missing_anchor_stops_even_without_market_data(self):
        self.poll(-10000)
        self.listener.get_best_bid_ask.return_value = None
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.assertTrue(self.ns["_shutdown_requested"])

    def pending_position_before_fill(self, size=6200):
        if size < 0:
            self.fire(fair_bid=0.00355, fair_ask=0.003551)
        else:
            self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.client.reset_mock()
        self.poll(size)

    def check_anchor(self):
        return self.ns["_triggered_stop_loss"]([self.market], self.listener)

    def test_rest_before_entry_fill_gets_one_three_second_wait_both_sides(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                self.pending_position_before_fill(side * 6200)
                self.assertIsNone(self.check_anchor())
                self.assertEqual(self.market.entry_anchor_retry_at, 1003)
                for timestamp in (1000.1, 1001, 1002.999):
                    self.ns["time"].monotonic.return_value = timestamp
                    self.assertIsNone(self.check_anchor())
                    self.assertIsNone(self.tp())
                    self.cycle()
                    self.assertFalse(self.ns["_shutdown_requested"])
                    self.assertEqual(self.market.entry_anchor_retry_at, 1003)
                self.assertEqual(self.client.mock_calls, [])
                messages = [call.args[0] for call in self.ns["logger"].warning.call_args_list]
                self.assertEqual(sum("retry anchor check in 3s" in line for line in messages), 1)

    def test_missing_entry_anchor_at_exact_deadline_requests_emergency_shutdown(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.ns["time"].monotonic.return_value = 1003
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertEqual(self.market.entry_anchor_retry_at, 1003)
        self.client.get_entry_first_fill_price.assert_called_once_with(30, "test-digest", 1)
        self.client.place_ioc_order.assert_not_called()

    def test_expired_wait_retains_existing_verified_reduce_only_emergency_close(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.assertEqual(self.client.mock_calls, [])
        self.ns["time"].monotonic.return_value = 1003
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.client.get_open_orders.return_value = []
        self.client.cancel_all_orders.return_value = {"data": {"cancelled_orders": []}}
        self.client.get_position_size.side_effect = [6200, 0]
        self.client.get_market_price.return_value = {
            "bid_x18": int(0.0036 * 10**18), "ask_x18": int(0.003601 * 10**18)}
        self.assertTrue(self.ns["_verified_emergency_cleanup"](
            [self.market], reason=self.ns["_shutdown_reason"]))
        self.client.place_ioc_order.assert_called_once()
        self.assertTrue(self.client.place_ioc_order.call_args.kwargs["reduce_only"])
        self.assertFalse(self.client.place_ioc_order.call_args.args[3])
        self.assertEqual(self.client.get_position_size.call_count, 2)

    def test_tp_builder_and_stop_checker_share_the_original_deadline(self):
        self.pending_position_before_fill()
        self.assertIsNone(self.tp())
        self.assertEqual(self.market.entry_anchor_retry_at, 1003)
        self.ns["time"].monotonic.return_value = 1002
        self.check_anchor()
        self.assertEqual(self.market.entry_anchor_retry_at, 1003)
        self.ns["time"].monotonic.return_value = 1003
        self.assertIsNone(self.tp())
        self.assertTrue(self.ns["_shutdown_requested"])
        self.check_anchor()
        self.client.get_entry_first_fill_price.assert_called_once_with(30, "test-digest", 1)

    def test_delayed_fill_arms_normal_stop_and_tp_without_extra_api_calls(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.ns["time"].monotonic.return_value = 1002
        self.entry_notification(6200, 0.0036)
        self.poll(6200, started=1002)
        self.assertIsNone(self.check_anchor())
        self.assertFalse(self.ns["_shutdown_requested"])
        self.assertIsNone(self.market.entry_anchor_retry_at)
        self.assertEqual(self.market.entry_pending_side, 0)
        self.assertAlmostEqual(self.tp().price, 0.003672)
        self.assertEqual(self.client.mock_calls, [])
        self.cycle()
        self.client.place_order.assert_called_once()
        self.client.place_ioc_order.assert_not_called()

    def test_newly_armed_stop_triggers_immediately_even_before_wait_deadline(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.ns["time"].monotonic.return_value = 1001
        self.entry_notification(6200, 0.0036)
        self.poll(6200, started=1001)
        self.listener.get_best_bid_ask.return_value = (0.00358, 0.003581)
        self.assertIsNotNone(self.check_anchor())
        self.assertIsNone(self.market.entry_anchor_retry_at)
        self.assertEqual(self.client.mock_calls, [])

    def test_grace_is_only_for_the_side_of_our_submitted_entry(self):
        self.fire()
        self.poll(-6200)
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertIsNone(self.market.entry_anchor_retry_at)

    def test_old_pending_entry_cannot_start_a_new_wait(self):
        self.pending_position_before_fill()
        self.ns["time"].monotonic.return_value = 1011
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertIsNone(self.market.entry_anchor_retry_at)

    def test_invalid_nonpositive_anchor_is_not_treated_as_fill_latency(self):
        self.pending_position_before_fill()
        self.market.stop_loss_entry_price = 0
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertIsNone(self.market.entry_anchor_retry_at)

    def test_already_armed_position_never_gets_a_second_anchor_wait(self):
        self.fire()
        self.enter(6200)
        self.assertEqual(self.market.entry_pending_side, 0)
        self.market.stop_loss_entry_price = None
        self.market.stop_loss_side = 0
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertIsNone(self.market.entry_anchor_retry_at)

    def test_confirmed_flat_retires_entry_and_unexpected_reopen_does_not_get_grace(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.ns["time"].monotonic.return_value = 1001
        self.poll(0, started=1001)
        self.check_anchor()
        self.ns["time"].monotonic.return_value = 1002
        self.poll(6200, started=1002)
        self.check_anchor()
        self.assertIsNone(self.market.entry_anchor_retry_at)
        self.assertIsNone(self.market.entry_order_digest)
        self.ns["time"].monotonic.return_value = 1003
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])

    def test_pending_fill_wait_does_not_need_market_data_or_rest_retries(self):
        self.pending_position_before_fill()
        self.listener.get_best_bid_ask.return_value = None
        self.check_anchor()
        self.assertEqual(self.market.entry_anchor_retry_at, 1003)
        self.assertFalse(self.ns["_shutdown_requested"])
        self.assertEqual(self.client.mock_calls, [])

    def test_verified_flat_clears_wait_for_next_entry(self):
        self.pending_position_before_fill()
        self.check_anchor()
        self.market.set_verified_flat()
        self.assertIsNone(self.market.entry_anchor_retry_at)
        self.assertEqual(self.market.entry_pending_side, 0)
        self.ns["time"].time.return_value = 1010
        self.ns["time"].monotonic.return_value = 1010
        self.fire()
        self.poll(6200, started=1010)
        self.check_anchor()
        self.assertEqual(self.market.entry_anchor_retry_at, 1013)
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_30bps_stop_uses_bid_for_long_and_ask_for_short(self):
        self.enter()
        self.listener.get_best_bid_ask.return_value = (0.003590, 0.003591)
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.listener.get_best_bid_ask.return_value = (0.003589, 0.003590)
        self.assertIsNotNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.market.set_verified_flat()
        self.enter(-10000)
        self.listener.get_best_bid_ask.return_value = (0.003609, 0.003610)
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.listener.get_best_bid_ask.return_value = (0.003610, 0.003611)
        self.assertIsNotNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))

    def check_profit(self, side, profit_bps):
        price = self.market.stop_loss_entry_price * (1 + side * profit_bps / 10000)
        self.listener.get_best_bid_ask.return_value = (
            (price, price + 0.000001) if side > 0 else (price - 0.000001, price))
        return self.ns["_triggered_stop_loss"]([self.market], self.listener)

    def test_trailing_keeps_initial_sl_until_100bps(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                self.assertIsNone(self.check_profit(side, 99.9))
                self.assertFalse(self.market.stop_loss_trailing_active)
                self.assertIsNone(self.check_profit(side, -29))
                trigger = self.check_profit(side, -31)
                self.assertIsNotNone(trigger)
                self.assertAlmostEqual(trigger[3], 0.0036 * (1 - side * 30 / 10000))

    def test_trailing_activates_at_100_and_locks_20bps_both_sides(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                self.assertIsNone(self.check_profit(side, 100))
                self.assertTrue(self.market.stop_loss_trailing_active)
                self.assertAlmostEqual(self.market.stop_loss_peak_bps, 100)
                self.assertIsNone(self.check_profit(side, 21))
                trigger = self.check_profit(side, 19)
                self.assertIsNotNone(trigger)
                self.assertAlmostEqual(trigger[3], 0.0036 * (1 + side * 20 / 10000))
                self.assertEqual(trigger[1], side * 10000)

    def test_trailing_ratchets_to_20_percent_and_never_moves_backward(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                for peak in (100, 150, 190):
                    self.assertIsNone(self.check_profit(side, peak))
                self.assertIsNone(self.check_profit(side, 50))
                self.assertAlmostEqual(self.market.stop_loss_peak_bps, 190)
                self.assertTrue(self.market.stop_loss_trailing_active)
                trigger = self.check_profit(side, 37)
                self.assertIsNotNone(trigger)
                self.assertAlmostEqual(trigger[3], 0.0036 * (1 + side * 38 / 10000))

    def test_non_executable_side_of_spread_cannot_activate_trailing(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                self.listener.get_best_bid_ask.return_value = (
                    (0.0036, 0.00365) if side > 0 else (0.00355, 0.0036))
                self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
                self.assertFalse(self.market.stop_loss_trailing_active)
                self.assertAlmostEqual(self.market.stop_loss_peak_bps, 0)

    def test_trailing_does_not_reprice_fixed_tp(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                original = self.tp()
                self.check_profit(side, 150)
                self.assertEqual(self.tp(), original)
                self.assertEqual(self.market.stop_loss_entry_price, 0.0036)

    def test_partial_exits_additions_and_nonflat_polls_preserve_trailing(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.market.set_verified_flat()
                self.enter(side * 10000)
                self.check_profit(side, 150)
                self.fill(-side * 2000, 0.00361)
                self.poll(side * 8000)
                self.fill(side * 1000, 0.00362)
                self.poll(side * 9000)
                self.assertAlmostEqual(self.market.stop_loss_peak_bps, 150)
                self.assertTrue(self.market.stop_loss_trailing_active)
                self.assertEqual(self.market.stop_loss_entry_price, 0.0036)
                self.assertIsNotNone(self.check_profit(side, 29))

    def test_all_flat_paths_reset_trailing_for_next_position(self):
        for reset in (lambda: self.fill(-10000, 0.00361),
                      lambda: self.poll(0), self.market.set_verified_flat):
            with self.subTest(reset=reset):
                self.market.set_verified_flat()
                self.enter()
                self.check_profit(1, 150)
                reset()
                self.assertEqual(self.market.stop_loss_peak_bps, 0)
                self.assertFalse(self.market.stop_loss_trailing_active)
                self.market.set_verified_flat()
                self.enter(-10000, 0.00362)
                self.assertIsNone(self.check_profit(-1, 0))
                self.assertFalse(self.market.stop_loss_trailing_active)

    def test_unexpected_reversal_cannot_borrow_an_old_entry_anchor(self):
        for poll_first in (False, True):
            with self.subTest(poll_first=poll_first):
                self.market.set_verified_flat()
                self.enter()
                self.check_profit(1, 150)
                if poll_first:
                    self.poll(-1000)
                self.market.apply_fill(-11000, 0.00362, "unrelated-order", first_fill=True)
                self.poll(-1000)
                self.check_anchor()
                self.assertTrue(self.ns["_shutdown_requested"])
                self.assertEqual(self.market.stop_loss_entry_price, 0.0036)
                self.ns["_shutdown_requested"] = False

    def test_missing_book_does_not_erase_active_trailing(self):
        self.enter()
        self.check_profit(1, 150)
        self.listener.get_best_bid_ask.return_value = None
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.assertAlmostEqual(self.market.stop_loss_peak_bps, 150)
        self.assertTrue(self.market.stop_loss_trailing_active)
        self.assertIsNotNone(self.check_profit(1, 29))

    def test_trailing_trigger_bypasses_submission_and_refresh_barriers(self):
        self.enter()
        self.check_profit(1, 150)
        self.market.require_position_refresh()
        self.ns["_rate_limit_until"] = 2000
        self.assertTrue(self.ns["_submission_blocked"](self.market))
        self.assertIsNotNone(self.check_profit(1, 29))

    def test_direction_change_during_book_read_does_not_use_wrong_book_side(self):
        self.enter()

        def reverse_during_read(_):
            self.fill(-20000, 0.0036)
            return 0.0035, 0.00365

        self.listener.get_best_bid_ask.side_effect = reverse_during_read
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))
        self.assertTrue(self.ns["_shutdown_requested"])
        self.assertFalse(self.market.stop_loss_trailing_active)
        self.assertEqual(self.market.stop_loss_peak_bps, 0)

    def test_trailing_uses_existing_verified_taker_cleanup_and_cooldown(self):
        self.enter()
        self.check_profit(1, 150)
        trigger = self.check_profit(1, 29)
        self.client.get_open_orders.return_value = []
        self.client.cancel_all_orders.return_value = {"data": {"cancelled_orders": []}}
        # The new SL sends before inventory queries; its first query sees flat.
        self.client.get_position_size.return_value = 0
        self.client.get_market_price.return_value = {
            "bid_x18": int(0.00361 * 10**18), "ask_x18": int(0.003611 * 10**18)}
        self.assertTrue(self.ns["_start_stop_loss_cooldown"]([self.market], trigger))
        self.client.place_ioc_order.assert_called_once()
        self.assertTrue(self.client.place_ioc_order.call_args.kwargs["reduce_only"])
        self.assertFalse(self.client.place_ioc_order.call_args.args[3])
        self.assertEqual(self.market.projected_position(), 0)
        self.assertFalse(self.market.stop_loss_trailing_active)
        self.assertEqual(self.ns["_stop_loss_cooldown_until"],
                         1000 + self.config.STOP_LOSS_COOLDOWN_SEC)

    def test_startup_requires_successful_inventory_refresh(self):
        self.ns["EmaFairValue"] = Mock()
        self.ns["BinanceWhisper"] = Mock()
        self.ns["KillSwitch"] = Mock()
        m = self.ns["MarketState"]("PUMP/USD", 30, {
            "price_increment_x18": 10**12, "size_increment": 100 * 10**18})
        self.assertFalse(m.position_refresh_ready())
        m.refresh_position_and_equity(None, None)
        self.assertFalse(m.position_refresh_ready())
        m.refresh_position_and_equity({"size": 0, "entry_price": None}, None)
        self.assertTrue(m.position_refresh_ready())

    def test_stop_does_not_wait_for_position_refresh_barrier(self):
        self.enter()
        self.market.require_position_refresh()
        self.listener.get_best_bid_ask.return_value = (0.003580, 0.003581)
        self.assertFalse(self.market.position_refresh_ready())
        self.assertIsNotNone(self.ns["_triggered_stop_loss"]([self.market], self.listener))

    def test_entry_is_immediate_and_uses_widened_ioc_limit(self):
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        args, kwargs = self.client.place_ioc_order.call_args
        self.assertGreater(args[1], 0.003601)
        self.assertGreaterEqual(args[2] * args[1], self.config.TAKER_MIN_NOTIONAL_USD)
        self.assertLessEqual(args[2] * args[1], self.config.MARKET_TAKER_MAX_NOTIONAL_USD["PUMP/USD"])
        self.assertFalse(kwargs.get("reduce_only", False))
        self.assertIsNotNone(self.market.entry_pending_until)
        self.assertFalse(self.market.position_refresh_ready())

    def test_open_long_or_short_blocks_all_new_signal_takers(self):
        for size in (-10000, 10000):
            with self.subTest(size=size):
                self.market.set_verified_flat()
                self.enter(size)
                self.fire()
                self.fire(fair_bid=0.003550, fair_ask=0.003551)
                self.client.place_ioc_order.assert_not_called()

    def test_stale_flat_snapshot_cannot_override_live_position(self):
        self.enter()
        self.fire(projected=0)
        self.client.place_ioc_order.assert_not_called()

    def test_pending_entry_requires_poll_started_after_expiry(self):
        self.fire()
        self.poll(0, started=1005)
        self.ns["time"].time.return_value = 1011
        self.ns["time"].monotonic.return_value = 1011
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.poll(0, started=1009)  # completed after expiry but started before it
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.poll(0, started=1011)
        self.fire()
        self.assertEqual(self.client.place_ioc_order.call_count, 2)

    def test_pending_guard_stays_while_nonflat_after_expiry(self):
        self.fire()
        self.enter()
        self.poll(10000, started=1020)
        self.assertTrue(self.market.entry_pending())
        self.fire()
        self.client.place_ioc_order.assert_called_once()

    def test_uncertain_entry_submission_requests_shutdown(self):
        self.client.place_ioc_order.side_effect = RuntimeError("connection lost")
        self.fire()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.fire()
        self.client.place_ioc_order.assert_called_once()

    def test_rate_limited_entry_keeps_pending_guard(self):
        self.client.place_ioc_order.side_effect = RuntimeError("status code 429")
        self.fire()
        self.assertFalse(self.ns["_shutdown_requested"])
        self.assertTrue(self.market.entry_pending())
        self.assertTrue(self.ns["_submission_blocked"](self.market))

    def no_cross_response(self):
        return {"status": "failure", "error_code": 2056,
                "error": "Your 'Immediate or Cancel' order does not cross the book. "
                         "Please adjust your order price or slippage.",
                "request_type": "execute_place_order"}

    def reject_uncrossed_entry(self, is_buy=True):
        def reject(*args, **kwargs):
            self.ns["time"].monotonic.return_value = 1000.125
            self.ns["time"].time.return_value = 1000.125
            raise RuntimeError(json.dumps(self.no_cross_response()))
        self.client.place_ioc_order.side_effect = reject
        if is_buy:
            self.fire()
        else:
            self.fire(fair_bid=0.00355, fair_ask=0.003551)

    def test_no_cross_classifier_requires_explicit_place_order_rejection(self):
        classify = self.ns["_is_ioc_no_cross_rejection"]
        for code in (2056, "2056"):
            for separators in ((",", ":"), (", ", ": ")):
                response = {**self.no_cross_response(), "error_code": code}
                self.assertTrue(classify(RuntimeError(json.dumps(response, separators=separators))))
        invalid = ["2056", "timeout after 2056", "Immediate or Cancel does not cross",
                   "null", "[]", "{}", '{"error_code":2056',
                   "timeout: " + json.dumps(self.no_cross_response())]
        for field, value in (("error_code", 20560), ("error_code", 2064),
                             ("status", "success"), ("request_type", "execute_cancel_orders"),
                             ("request_type", None)):
            invalid.append(json.dumps({**self.no_cross_response(), field: value}))
        for text in invalid:
            with self.subTest(text=text):
                self.assertFalse(classify(RuntimeError(text)))

    def test_uncrossed_buy_and_sell_skip_without_shutdown_failure_count_or_retry(self):
        for is_buy in (True, False):
            with self.subTest(is_buy=is_buy):
                self.setUp()
                self.reject_uncrossed_entry(is_buy)
                self.assertFalse(self.ns["_shutdown_requested"])
                self.assertEqual(self.market.projected_position(), 0)
                self.assertIsNone(self.market.stop_loss_entry_price)
                self.assertTrue(self.market.entry_pending())
                self.assertFalse(self.market.position_refresh_ready())
                self.market.kill_switch.report_action_failure.assert_not_called()
                self.client.place_ioc_order.assert_called_once()
                self.assertEqual(len(self.client.mock_calls), 1)
                self.fire()
                self.client.place_ioc_order.assert_called_once()

    def test_uncrossed_entry_requires_snapshot_started_after_rejection(self):
        self.reject_uncrossed_entry()
        self.client.place_ioc_order.side_effect = None
        self.ns["time"].time.return_value = 1006
        self.ns["time"].monotonic.return_value = 1006
        self.fire()
        self.poll(0, started=1000.1)  # Request began before the rejection.
        self.assertFalse(self.market.position_refresh_ready())
        self.assertTrue(self.market.entry_pending())
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.poll(0, started=1006)
        self.assertTrue(self.market.position_refresh_ready())
        self.assertFalse(self.market.entry_pending())
        self.fire()
        self.assertEqual(self.client.place_ioc_order.call_count, 2)
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_uncrossed_entry_preserves_five_second_cooldown_and_original_limit(self):
        self.reject_uncrossed_entry()
        original = self.client.place_ioc_order.call_args
        self.client.place_ioc_order.side_effect = None
        self.poll(0, started=1001)
        self.ns["time"].time.return_value = 1004.999
        self.ns["time"].monotonic.return_value = 1004.999
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.ns["time"].time.return_value = 1005
        self.ns["time"].monotonic.return_value = 1005
        self.fire()
        self.assertEqual(self.client.place_ioc_order.call_count, 2)
        self.assertEqual(self.client.place_ioc_order.call_args, original)
        self.poll(6200, started=1006)
        self.entry_notification()
        self.assertEqual(self.market.stop_loss_snapshot(), (6200, 0.0036, 1))
        self.assertTrue(self.tp().reduce_only)

    def test_uncrossed_entry_waits_for_new_signal_not_blind_retry(self):
        self.reject_uncrossed_entry()
        self.poll(0, started=1006)
        self.ns["time"].time.return_value = 1006
        self.ns["time"].monotonic.return_value = 1006
        self.fire(fair_bid=0.003600, fair_ask=0.003601)
        self.client.place_ioc_order.assert_called_once()
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_uncrossed_entry_does_not_erase_unexpected_real_inventory(self):
        self.reject_uncrossed_entry()
        self.ns["time"].time.return_value = 1006
        self.ns["time"].monotonic.return_value = 1006
        self.poll(6200, started=1006)
        self.fire()
        self.client.place_ioc_order.assert_called_once()
        self.assertEqual(self.market.projected_position(), 6200)
        self.check_anchor()
        self.assertTrue(self.ns["_shutdown_requested"])

    def test_uncrossed_rejection_logs_order_and_decision_book(self):
        self.reject_uncrossed_entry()
        args = self.client.place_ioc_order.call_args.args
        logs = [call.args[0] for call in self.ns["logger"].info.call_args_list]
        message, = [line for line in logs if "IOC did not cross (2056)" in line]
        self.assertIn("side=BUY", message)
        self.assertIn(f"limit={args[1]!r}", message)
        self.assertIn(f"size={args[2]:.6f}", message)
        self.assertIn("decision_bid=0.0036", message)
        self.assertIn("decision_ask=0.003601", message)
        self.assertIn("edge_bps=", message)

    def test_other_venue_rejection_still_uses_existing_shutdown_policy(self):
        self.client.place_ioc_order.side_effect = RuntimeError(json.dumps(
            {**self.no_cross_response(), "error_code": 9999}))
        self.fire()
        self.assertTrue(self.ns["_shutdown_requested"])
        self.market.kill_switch.report_action_failure.assert_called_once()

    def test_no_cross_exception_does_not_bypass_emergency_close_verification(self):
        self.client.get_position_size.return_value = 6200
        self.client.get_market_price.return_value = {
            "bid_x18": 3600000000000000, "ask_x18": 3601000000000000}
        self.client.place_ioc_order.side_effect = RuntimeError(json.dumps(self.no_cross_response()))
        self.assertFalse(self.ns["_close_and_verify_position"](self.market))
        self.assertEqual(self.client.place_ioc_order.call_count, self.config.SHUTDOWN_MAX_ATTEMPTS)
        self.assertTrue(all(call.kwargs["reduce_only"]
                            for call in self.client.place_ioc_order.call_args_list))

    def test_taker_limits_cross_observed_book_both_sides_and_respect_sizing(self):
        # Includes the last recorded incident book, .003655/.003656.
        for bid_ticks in (3000, 3600, 3655, 3677, 4000):
            for spread_ticks in (1, 2, 5, 10):
                bid, ask = bid_ticks * 1e-6, (bid_ticks + spread_ticks) * 1e-6
                for edge in (9.00001, 9.1, 10, 15, 20, 40, 100):
                    for is_buy in (True, False):
                        with self.subTest(bid=bid, ask=ask, edge=edge, is_buy=is_buy):
                            fair_bid = (ask * (1 + edge / 10000) if is_buy
                                        else bid / (1 + edge / 10000) - 1e-6)
                            fair_ask = fair_bid + 1e-6 if is_buy else bid / (1 + edge / 10000)
                            order, actual_edge, _ = self.ns["taker"].decide_taker(
                                fair_bid, fair_ask, bid, ask, [(bid, 1000000)], [(ask, 1000000)],
                                0, 40, 40, 1e-6, 100, 20)
                            self.assertIsNotNone(order)
                            self.assertEqual(order.is_buy, is_buy)
                            self.assertGreater(actual_edge, 9)
                            if is_buy:
                                self.assertGreaterEqual(order.price, ask)
                            else:
                                self.assertLessEqual(order.price, bid)
                            self.assertFalse(order.reduce_only)
                            self.assertEqual(order.size % 100, 0)
                            self.assertGreaterEqual(order.size * order.price, 20 - 1e-9)
                            self.assertLessEqual(order.size * (order.price if is_buy else bid), 40 + 1e-9)

    def test_entry_slippage_adds_exactly_two_ticks_to_existing_limits_both_sides(self):
        tick = 0.000001
        bid, ask = 0.003678, 0.003679
        for is_buy in (True, False):
            for edge in (9.1, 15, 40):
                with self.subTest(is_buy=is_buy, edge=edge):
                    fair_bid = ask * (1 + edge / 10000) if is_buy else bid / (1 + edge / 10000) - tick
                    fair_ask = fair_bid + tick if is_buy else bid / (1 + edge / 10000)
                    params = (fair_bid, fair_ask, bid, ask, [(bid, 100000)], [(ask, 100000)],
                              0, 40, 40, tick, 100, 20)
                    with patch.object(self.config, "TAKER_EXTRA_SLIPPAGE_TICKS", 0):
                        original, original_edge, original_fraction = self.ns["taker"].decide_taker(*params)
                    widened, widened_edge, widened_fraction = self.ns["taker"].decide_taker(*params)
                    difference = widened.price - original.price
                    self.assertAlmostEqual(difference, 2 * tick if is_buy else -2 * tick)
                    self.assertAlmostEqual(widened.price / tick, round(widened.price / tick))
                    self.assertEqual((widened_edge, widened_fraction), (original_edge, original_fraction))
                    if is_buy and edge == 9.1:
                        self.assertAlmostEqual(original.price, 0.003680)
                        self.assertAlmostEqual(widened.price, 0.003682)

    def test_entry_depth_check_uses_widened_limit(self):
        bid, ask = 0.003678, 0.003679
        params = (ask * (1 + 9.1 / 10000), ask * (1 + 9.1 / 10000) + 1e-6,
                  bid, ask, [(bid, 100000)], [(0.003681, 100000)],
                  0, 40, 40, 1e-6, 100, 20)
        with patch.object(self.config, "TAKER_EXTRA_SLIPPAGE_TICKS", 0):
            original, _, _ = self.ns["taker"].decide_taker(*params)
        self.assertIsNone(original)
        widened, _, _ = self.ns["taker"].decide_taker(*params)
        self.assertIsNotNone(widened)
        self.assertAlmostEqual(widened.price, 0.003682)

    def test_open_position_ignores_dynamic_maker_and_opposite_taker_exits(self):
        self.enter()
        decision = SimpleNamespace(
            new_bias="Ask", edge_regime="Negative", inventory_regime="Long",
            signed_edge_bps=-50, entry_threshold_bps=10,
            bid=self.strategy.Order(True, 0.003500, 10000, False),
            ask=self.strategy.Order(False, 0.003590, 10000, True))
        self.strategy.decide = Mock(return_value=decision)
        self.market.fair_value.fair_bid = 0.003550
        self.market.fair_value.fair_ask = 0.003551
        self.cycle()
        self.client.place_order.assert_called_once()
        args, kwargs = self.client.place_order.call_args
        self.assertAlmostEqual(args[1], 0.003672)
        self.assertFalse(args[3])
        self.assertTrue(kwargs["reduce_only"])
        self.client.place_ioc_order.assert_not_called()

    def test_flat_cycle_never_places_maker_entry(self):
        self.cycle()
        self.client.place_order.assert_not_called()
        self.client.place_ioc_order.assert_called_once()

    def test_tp_is_not_repriced_on_signal_or_partial_fill(self):
        self.enter()
        self.cycle()
        self.fill(-3000, 0.003672)
        self.poll(7000)
        self.market.fair_value.fair_bid = 0.003500
        self.market.fair_value.fair_ask = 0.003501
        self.cycle()
        self.client.place_order.assert_called_once()
        self.client.cancel_and_place.assert_not_called()
        self.client.place_ioc_order.assert_not_called()

    def test_fixed_tp_is_renewed_before_ten_minute_expiry(self):
        self.enter()
        self.cycle()
        self.ns["time"].monotonic.return_value = 1571
        self.cycle()
        self.client.cancel_and_place.assert_called_once()
        args, kwargs = self.client.cancel_and_place.call_args
        self.assertAlmostEqual(args[2], 0.003672)
        self.assertTrue(kwargs["reduce_only"])

    def test_replacement_after_fill_guard_is_preserved(self):
        self.enter()
        self.cycle()
        self.ns["time"].monotonic.return_value = 1571
        self.client.cancel_and_place.side_effect = RuntimeError("execute_cancel_and_place 2120")
        self.cycle()
        self.assertTrue(self.market.ask_resting.uncertain)
        self.assertFalse(self.market.position_refresh_ready())
        self.client.place_order.assert_called_once()
        self.cycle()
        self.client.place_order.assert_called_once()

    def test_post_only_cross_rejection_is_not_changed_to_taker_exit(self):
        self.enter()
        self.client.place_order.side_effect = RuntimeError("post-only order would cross")
        self.cycle()
        self.client.place_ioc_order.assert_not_called()
        self.assertFalse(self.market.ask_resting.is_active())

    def test_oversized_tp_remainder_is_cancelled_before_next_entry(self):
        self.enter()
        self.cycle()
        self.fill(-10000, 0.003672)
        self.cycle()
        self.client.cancel_order.assert_called_once()
        self.client.place_ioc_order.assert_not_called()
        self.assertFalse(self.market.position_refresh_ready())
        self.poll(0, started=1001)
        self.cycle()
        self.client.place_ioc_order.assert_called_once()


if __name__ == "__main__":
    unittest.main()
