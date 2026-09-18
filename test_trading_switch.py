"""Offline master-switch regressions: AST definitions/mocks, never a real SDK."""

import ast
from pathlib import Path
import threading
from types import SimpleNamespace
import unittest
from unittest.mock import Mock

import test_d_strategy as fixtures


ROOT = Path(__file__).parent
WRITES = ("place_order", "place_ioc_order", "cancel_and_place", "cancel_order", "cancel_all_orders")


class TradingSwitchTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.DStrategyTests()
        self.env.setUp()
        self.ns = self.env.ns
        self.cfg = self.env.config
        self.cfg.TRADING_ENABLED = False
        self.m = self.env.market
        self.client = self.env.client

    def assert_no_writes(self):
        for name in WRITES:
            getattr(self.client, name).assert_not_called()

    def messages(self):
        logger = self.ns["logger"]
        return [call.args[0] for method in (logger.info, logger.debug, logger.warning, logger.critical)
                for call in method.call_args_list]

    def test_default_on_and_disabled_submission_barrier(self):
        self.assertIs(fixtures.load_definitions()["config"].TRADING_ENABLED, True)
        self.assertTrue(self.ns["_submission_blocked"](self.m))
        self.cfg.TRADING_ENABLED = True
        self.assertFalse(self.ns["_submission_blocked"](self.m))

    def test_off_continues_all_calculations_and_bbo_without_reserving_entry(self):
        self.env.binance.get_best_bid_ask.return_value = (.0036, .003601)
        self.ns["taker"].decide_taker = Mock(wraps=self.ns["taker"].decide_taker)
        for now in (1000, 1000.1, 1000.2, 1001):
            self.ns["time"].time.return_value = now
            self.env.cycle()
        self.assertEqual(self.m.fair_value.update.call_count, 4)
        self.assertEqual(self.m.binance_whisper.update.call_count, 4)
        self.assertEqual(self.ns["taker"].decide_taker.call_count, 4)
        self.assertEqual(self.ns["bbo_recorder"].record.call_count, 4)
        self.assertTrue(all(call.args[3] == "O" for call in self.ns["bbo_recorder"].record.call_args_list))
        self.assertTrue(any("execution=OBSERVE" in msg for msg in self.messages()))
        signals = [msg for msg in self.messages() if "OBSERVE_SIGNAL" in msg]
        self.assertEqual(len(signals), 2)
        self.assertTrue(all("side=BUY" in msg and "reason=trading_disabled" in msg for msg in signals))
        self.assertIsNone(self.m.entry_pending_until)
        self.assertEqual(self.m.last_taker_fire_time, 0)
        self.assertEqual(self.m.projected_position(), 0)
        self.assert_no_writes()

    def test_off_records_cached_phoenix_allow_and_skip_not_fills(self):
        self.cfg.PHOENIX_ENTRY_FILTER_ENABLED = True
        permission = SimpleNamespace(side=1, green=15, candle_close_ms=999000)
        self.m.phoenix_entry_filter = SimpleNamespace(snapshot=Mock(return_value=permission))
        self.env.cycle()
        permission.side = -1
        self.ns["time"].time.return_value = 1001
        self.env.cycle()
        signals = [msg for msg in self.messages() if "OBSERVE_SIGNAL" in msg]
        self.assertTrue(any("phoenix_decision=ALLOWED" in msg for msg in signals))
        self.assertTrue(any("phoenix_decision=SKIPPED" in msg for msg in signals))
        self.assertTrue(all("not an order or simulated fill" in msg for msg in signals))
        self.m.phoenix_entry_filter.snapshot.assert_called()
        self.ns["time"].sleep.assert_not_called()
        self.assert_no_writes()

    def test_off_logs_non_candidates_and_keeps_short_candidates(self):
        self.m.fair_value.fair_bid = .0036
        self.m.fair_value.fair_ask = .003601
        self.env.cycle()
        self.assertTrue(any("OBSERVE_SIGNAL candidate=NONE" in msg for msg in self.messages()))
        self.m.fair_value.fair_bid = .00355
        self.m.fair_value.fair_ask = .003551
        self.ns["time"].time.return_value = 1001
        self.env.cycle()
        self.assertTrue(any("OBSERVE_SIGNAL side=SELL" in msg for msg in self.messages()))
        self.assert_no_writes()

    def test_off_continues_ema_despite_other_submission_barrier(self):
        self.m.required_position_refresh_version = 99
        self.ns["_rate_limit_until"] = 1005
        self.env.cycle()
        self.m.fair_value.update.assert_called_once()
        self.assertTrue(any("reason=other_submission_barrier" in msg for msg in self.messages()))
        self.assert_no_writes()

    def test_off_missing_book_never_cancels_existing_digest(self):
        self.m.bid_resting.digest = "synthetic-resting"
        self.env.listener.get_best_bid_ask.return_value = None
        self.env.cycle()
        self.assertEqual(self.m.bid_resting.digest, "synthetic-resting")
        self.assert_no_writes()

    def test_direct_entry_maker_and_cancel_routes_do_nothing_while_off(self):
        self.env.fire()
        order = SimpleNamespace(price=.0036, size=6000, is_buy=True, reduce_only=False)
        self.ns["apply_side"](self.m, self.m.bid_resting, order, "bid")
        self.m.bid_resting.digest = "synthetic-resting"
        self.ns["cancel_if_resting"](self.m, self.m.bid_resting, "bid")
        self.assertEqual(self.m.bid_resting.digest, "synthetic-resting")
        self.assert_no_writes()

    def test_stop_checker_off_does_not_recover_anchor_or_trigger_a_close(self):
        self.env.enter()
        self.env.listener.get_best_bid_ask.return_value = (.002, .002001)
        self.assertIsNone(self.ns["_triggered_stop_loss"]([self.m], self.env.listener))
        self.client.get_entry_first_fill_price.assert_not_called()
        self.assert_no_writes()

    def test_enabled_entry_and_d_take_profit_still_execute(self):
        self.cfg.TRADING_ENABLED = True
        self.env.fire()
        self.client.place_ioc_order.assert_called_once()
        self.env.enter()
        self.env.cycle()
        self.client.place_order.assert_called_once()
        self.assertTrue(self.client.place_order.call_args.kwargs["reduce_only"])

    def test_startup_requires_flat_and_no_orders_without_cancelling(self):
        self.client.get_subaccount_info.return_value = {"perp_balances": []}
        self.client.get_open_orders.return_value = []
        self.assertTrue(self.ns["_observation_startup_is_clear"]([self.m]))
        self.assertTrue(self.m.position_refresh_ready())
        self.client.get_open_orders.return_value = [{"digest": "existing-order"}]
        self.assertFalse(self.ns["_observation_startup_is_clear"]([self.m]))
        self.assert_no_writes()

    def test_startup_rejects_both_position_sides_and_even_dust(self):
        for amount in ("1", "-1", str(6200 * 10**18), str(-6200 * 10**18)):
            self.client.get_subaccount_info.return_value = {"perp_balances": [
                {"product_id": 30, "balance": {"amount": amount}}]}
            self.assertFalse(self.ns["_observation_startup_is_clear"]([self.m]))
            self.assert_no_writes()

    def test_startup_accepts_sdk_object_shapes_and_zero_balance(self):
        self.client.get_subaccount_info.return_value = SimpleNamespace(perp_balances=[
            SimpleNamespace(product_id=30, balance=SimpleNamespace(amount="0"))])
        self.client.get_open_orders.return_value = []
        self.assertTrue(self.ns["_observation_startup_is_clear"]([self.m]))
        self.assert_no_writes()

    def test_startup_read_failure_or_bad_amount_fails_closed(self):
        self.client.get_subaccount_info.side_effect = RuntimeError("synthetic API outage")
        self.assertFalse(self.ns["_observation_startup_is_clear"]([self.m]))
        self.client.get_subaccount_info.side_effect = None
        self.client.get_subaccount_info.return_value = {"perp_balances": [
            {"product_id": 30, "balance": {"amount": "NaN"}}]}
        self.assertFalse(self.ns["_observation_startup_is_clear"]([self.m]))
        self.assert_no_writes()

    def prepare_main(self):
        main = next(node for node in ast.parse((ROOT / "main.py").read_text()).body
                    if isinstance(node, ast.FunctionDef) and node.name == "main")
        exec(compile(ast.fix_missing_locations(ast.Module(body=[main], type_ignores=[])),
                     "main.py (offline)", "exec"), self.ns)
        self.m.leverage = 10
        self.m.binance_symbol = "pumpusdt"
        self.m.last_position_poll = 0
        self.client.get_all_products.return_value = {"perp_products": [
            {"product_id": 30, "book_info": {"price_increment_x18": 10**12,
              "size_increment": 100 * 10**18, "min_size": 100 * 10**18}}]}
        self.client.get_subaccount_info.return_value = {"perp_balances": []}
        self.client.get_open_orders.return_value = []
        self.client.get_subaccount_hex.return_value = "synthetic-subaccount"
        self.client.get_market_price.return_value = {"bid_x18": int(.0036 * 10**18),
                                                      "ask_x18": int(.003601 * 10**18)}
        listener = self.env.listener
        listener.start = Mock()
        listener.seed_from_rest = Mock()
        listener.get_new_fills = Mock(return_value=[])
        def finish(*args):
            self.ns["_shutdown_requested"] = True  # End after exactly one real cycle.
        listener.wait_for_update = Mock(side_effect=finish)
        self.env.binance.start = Mock()
        self.ns.update(
            signal=SimpleNamespace(SIGINT=2, signal=Mock()),
            NadoListener=Mock(return_value=listener),
            BinanceListener=Mock(return_value=self.env.binance),
            MarketState=Mock(return_value=self.m),
            threading=SimpleNamespace(Event=threading.Event, Thread=Mock(return_value=Mock())),
            _triggered_stop_loss=Mock(return_value=None),
            _verified_emergency_cleanup=Mock(return_value=True),
        )

    def test_full_off_startup_loop_and_shutdown_have_zero_writes(self):
        self.prepare_main()
        self.ns["_rate_limit_until"] = 1005  # Observation must not sleep instead of calculating.
        self.ns["main"]()
        self.env.listener.start.assert_called_once()
        self.env.binance.start.assert_called_once()
        self.m.fair_value.update.assert_called_once()
        self.ns["_triggered_stop_loss"].assert_not_called()
        self.ns["_verified_emergency_cleanup"].assert_not_called()
        self.ns["bbo_recorder"].close.assert_called_once()
        self.assert_no_writes()

    def test_full_on_keeps_original_entry_and_verified_shutdown_cleanup(self):
        self.prepare_main()
        self.cfg.TRADING_ENABLED = True
        self.ns["main"]()
        self.client.place_ioc_order.assert_called_once()
        self.ns["_triggered_stop_loss"].assert_called_once()
        self.ns["_verified_emergency_cleanup"].assert_called_once_with([self.m])

    def test_refusal_does_not_start_feeds_or_run_cleanup(self):
        self.prepare_main()
        self.client.get_open_orders.return_value = [{"digest": "existing-order"}]
        self.ns["main"]()
        self.env.listener.start.assert_not_called()
        self.ns["_verified_emergency_cleanup"].assert_not_called()
        self.assert_no_writes()

    def test_invalid_switch_type_refuses_before_api_access(self):
        self.prepare_main()
        self.cfg.TRADING_ENABLED = "False"
        self.ns["main"]()
        self.client.get_all_products.assert_not_called()
        self.assert_no_writes()


class ExecutionBarrierTests(unittest.TestCase):
    def setUp(self):
        selected = {"_require_trading_enabled", *WRITES, "get_all_products"}
        tree = ast.parse((ROOT / "nado_client.py").read_text())
        definitions = [node for node in tree.body if isinstance(node, ast.FunctionDef)
                       and node.name in selected]
        self.ns = {
            "config": SimpleNamespace(TRADING_ENABLED=False), "get_client": Mock(),
            "_build_order": Mock(return_value="synthetic-built-order"),
            "OrderType": SimpleNamespace(POST_ONLY="POST_ONLY", IOC="IOC"),
            "PlaceOrderParams": Mock(), "CancelOrdersParams": Mock(),
            "CancelProductOrdersParams": Mock(), "get_subaccount_hex": Mock(),
        }
        exec(compile(ast.fix_missing_locations(ast.Module(body=definitions, type_ignores=[])),
                     "nado_client.py (offline)", "exec"), self.ns)

    def test_all_execution_wrappers_block_before_client_or_order_construction(self):
        calls = {
            "place_order": (30, .0036, 6000, True, 10**12, 100 * 10**18),
            "place_ioc_order": (30, .0036, 6000, True, 10**12, 100 * 10**18),
            "cancel_and_place": (30, "digest", .0036, 6000, True, 10**12, 100 * 10**18),
            "cancel_order": (30, "digest"), "cancel_all_orders": (30,),
        }
        for value in (False, None, 0, "True", "False"):
            self.ns["config"].TRADING_ENABLED = value
            for name, args in calls.items():
                with self.subTest(value=value, route=name):
                    with self.assertRaisesRegex(RuntimeError, "all order actions are disabled"):
                        self.ns[name](*args)
                    self.ns["get_client"].assert_not_called()
                    self.ns["_build_order"].assert_not_called()

    def test_protective_reduce_only_ioc_also_blocks_in_strict_off_mode(self):
        with self.assertRaises(RuntimeError):
            self.ns["place_ioc_order"](30, .0036, 6000, False, 10**12, 100 * 10**18,
                                        reduce_only=True)
        self.ns["get_client"].assert_not_called()

    def test_on_passes_original_order_parameters(self):
        self.ns["config"].TRADING_ENABLED = True
        self.ns["place_ioc_order"](30, .0036, 6000, False, 10**12, 100 * 10**18, reduce_only=True)
        self.ns["_build_order"].assert_called_once_with(
            30, .0036, 6000, False, 10**12, 100 * 10**18, "IOC", True, 10.0)
        self.ns["get_client"].return_value.market.place_order.assert_called_once()

    def test_read_only_queries_remain_available_while_off(self):
        self.ns["get_all_products"]()
        self.ns["get_client"].return_value.context.engine_client.get_all_products.assert_called_once()


if __name__ == "__main__":
    unittest.main()
