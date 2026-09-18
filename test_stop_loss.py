"""Offline stop/reconciliation regressions. No SDK, log files or venue calls."""
import ast
from pathlib import Path
import unittest
from unittest.mock import Mock
import test_d_strategy as fixtures


class StopLossTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.DStrategyTests()
        self.env.setUp()
        self.m = self.env.market
        self.ns = self.env.ns

    def now(self, value):
        self.ns["time"].monotonic.return_value = value
        self.ns["time"].time.return_value = value

    def first_fill(self, side=1, price=0.0036, digest=None, first=True):
        return self.m.apply_fill(side * 6200, price,
                                 digest or self.m.entry_order_digest, first_fill=first)

    def test_incident_rest_then_delayed_entry_never_doubles_size(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                self.env.pending_position_before_fill(side * 6200)
                self.env.check_anchor()
                self.now(1002)
                self.assertTrue(self.first_fill(side))
                # Crucially assert BEFORE any repairing REST poll.
                self.assertEqual(self.m.stop_loss_snapshot(), (side * 6200, 0.0036, side))
                self.assertFalse(self.ns["_shutdown_requested"])

    def test_incident_flat_then_delayed_exit_never_creates_phantom_position(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                self.env.pending_position_before_fill(side * 6200)
                self.first_fill(side)
                self.now(1012)
                self.env.poll(0, started=1012)
                self.assertFalse(self.first_fill(-side, digest="old-tp"))
                self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
                self.assertIsNone(self.env.tp())
                self.env.client.place_order.assert_not_called()

    def test_fill_before_snapshot_provisions_once_and_does_not_wait_to_protect(self):
        self.env.fire()
        self.now(1000.5)
        self.assertTrue(self.first_fill())
        self.assertEqual(self.m.stop_loss_snapshot(), (6200, 0.0036, 1))
        self.env.listener.get_best_bid_ask.return_value = (0.00358, 0.003581)
        self.assertIsNotNone(self.env.check_anchor())
        # A flat response that was requested before the fill must be ignored.
        version = self.m.position_refresh_version
        self.env.poll(0, started=1000.1)
        self.assertEqual(self.m.position_refresh_version, version)
        self.assertEqual(self.m.stop_loss_entry_price, 0.0036)
        self.assertEqual(self.m.projected_position(), 6200)
        self.assertTrue(self.m.entry_pending())
        self.env.poll(6200, started=1000.6)
        self.assertEqual(self.m.stop_loss_snapshot(), (6200, 0.0036, 1))

    def test_stale_flat_reply_cannot_erase_armed_stop(self):
        self.env.pending_position_before_fill()
        self.now(1002)
        self.first_fill()
        self.env.poll(0, started=1001)
        self.assertEqual(self.m.stop_loss_snapshot(), (6200, 0.0036, 1))
        self.env.listener.get_best_bid_ask.return_value = (0.00358, 0.003581)
        self.assertIsNotNone(self.env.check_anchor())

    def test_older_rest_reply_cannot_overwrite_newer_snapshot(self):
        self.env.pending_position_before_fill()
        self.first_fill()
        self.env.poll(5200, started=1003)
        version = self.m.position_refresh_version
        self.env.poll(6200, started=1002)
        self.assertEqual(self.m.projected_position(), 5200)
        self.assertEqual(self.m.position_refresh_version, version)

    def test_cleanup_rejects_inflight_nonflat_snapshot_and_old_fill(self):
        self.env.pending_position_before_fill()
        old_digest = self.m.entry_order_digest
        self.now(1005)
        self.m.set_verified_flat()
        self.env.poll(6200, started=1004)
        self.assertFalse(self.first_fill(digest=old_digest))
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))

    def test_duplicate_and_later_partial_fill_do_not_move_anchor_or_trailing(self):
        self.env.pending_position_before_fill()
        self.first_fill()
        self.m.update_protective_stop(0.003654)
        peak = self.m.stop_loss_peak_bps
        self.assertFalse(self.first_fill(price=0.0037))
        self.assertFalse(self.first_fill(price=0.0038, first=False))
        self.env.poll(7000)
        self.assertEqual(self.m.stop_loss_snapshot(), (7000, 0.0036, 1))
        self.assertEqual(self.m.stop_loss_peak_bps, peak)
        self.assertTrue(self.m.stop_loss_trailing_active)

    def test_later_partial_arriving_first_waits_for_real_first_fill(self):
        self.env.pending_position_before_fill()
        self.assertFalse(self.first_fill(price=0.0038, first=False))
        self.assertIsNone(self.m.stop_loss_entry_price)
        self.env.check_anchor()
        self.assertEqual(self.m.entry_anchor_retry_at, 1003)
        self.assertTrue(self.first_fill(price=0.0036, first=True))
        self.assertAlmostEqual(self.env.tp().price, 0.003672)

    def test_unrelated_same_side_order_cannot_arm_stop(self):
        self.env.pending_position_before_fill()
        self.assertFalse(self.first_fill(digest="someone-elses-order"))
        self.assertIsNone(self.m.stop_loss_entry_price)

    def test_old_entry_fill_cannot_arm_next_trade(self):
        self.env.pending_position_before_fill()
        old_digest = self.m.entry_order_digest
        self.first_fill()
        self.now(1012)
        self.env.poll(0, started=1012)
        self.env.client.place_ioc_order.return_value = {"data": {"digest": "next-entry"}}
        self.env.fire()
        self.env.poll(6200, started=1012)
        self.assertFalse(self.first_fill(digest=old_digest))
        self.assertIsNone(self.m.stop_loss_entry_price)
        self.assertTrue(self.first_fill(price=0.00361, digest="next-entry"))

    def test_one_recovery_after_three_seconds_both_sides(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                self.env.pending_position_before_fill(side * 6200)
                self.env.client.get_entry_first_fill_price.return_value = 0.0036
                self.env.check_anchor()
                self.now(1002.999)
                self.env.check_anchor()
                self.env.client.get_entry_first_fill_price.assert_not_called()
                self.now(1003)
                self.env.check_anchor()
                self.env.check_anchor()
                self.env.tp()
                self.env.client.get_entry_first_fill_price.assert_called_once_with(
                    30, "test-digest", side)
                self.assertEqual(self.m.stop_loss_snapshot(), (side * 6200, 0.0036, side))
                self.assertFalse(self.ns["_shutdown_requested"])

    def test_recovered_anchor_checks_breached_stop_in_same_call(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                self.env.pending_position_before_fill(side * 6200)
                self.env.client.get_entry_first_fill_price.return_value = 0.0036
                self.env.listener.get_best_bid_ask.return_value = (
                    (0.00358, 0.003581) if side > 0 else (0.003619, 0.00362))
                self.env.check_anchor()
                self.now(1003)
                trigger = self.env.check_anchor()
                self.assertIsNotNone(trigger)
                self.assertEqual(trigger[1:3], (side * 6200, 0.0036))

    def test_recovery_then_websocket_fill_is_idempotent(self):
        self.env.pending_position_before_fill()
        self.env.client.get_entry_first_fill_price.return_value = 0.0036
        self.env.check_anchor()
        self.now(1003)
        self.env.check_anchor()
        self.m.update_protective_stop(0.003654)
        self.assertFalse(self.first_fill())
        self.assertEqual(self.m.projected_position(), 6200)
        self.assertAlmostEqual(self.m.stop_loss_peak_bps, 150)

    def test_history_timeout_empty_or_invalid_data_never_hammer_api(self):
        for value in (None, 0, -1, float("nan"), float("inf"), TimeoutError("timeout")):
            with self.subTest(value=value):
                self.setUp()
                self.env.pending_position_before_fill()
                lookup = self.env.client.get_entry_first_fill_price
                if isinstance(value, Exception):
                    lookup.side_effect = value
                else:
                    lookup.return_value = value
                self.env.check_anchor()
                self.now(1003)
                for _ in range(5):
                    self.env.check_anchor()
                    self.env.tp()
                lookup.assert_called_once()
                self.assertTrue(self.ns["_shutdown_requested"])
                self.assertIsNone(self.m.stop_loss_entry_price)

    def test_close_during_recovery_cannot_resurrect_entry(self):
        self.env.pending_position_before_fill()
        def close_during_lookup(*_):
            self.env.poll(0, started=1003)
            return 0.0036
        self.env.client.get_entry_first_fill_price.side_effect = close_during_lookup
        self.env.check_anchor()
        self.now(1003)
        self.env.check_anchor()
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_pending_flat_anchor_expires_without_reopening(self):
        self.env.fire()
        digest = self.m.entry_order_digest
        self.first_fill()
        self.now(1011)
        self.env.poll(0, started=1011)
        self.assertFalse(self.m.entry_pending())
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
        self.assertFalse(self.first_fill(digest=digest))

    def test_full_process_fill_queue_keeps_inventory_authoritative(self):
        self.env.pending_position_before_fill()
        fill = {"product_id": 30, "is_bid": True, "size": 6200, "price": 0.0036,
                "fee": 0.035, "is_taker": True, "order_digest": "test-digest",
                "first_fill": True, "timestamp": "123", "submission_idx": 42}
        self.env.listener.get_new_fills = lambda: [fill]
        self.ns["process_new_fills"](self.env.listener, {30: self.m})
        self.assertEqual(self.m.stop_loss_snapshot(), (6200, 0.0036, 1))
        self.ns["process_new_fills"](self.env.listener, {30: self.m})
        self.assertEqual(self.m.stop_loss_snapshot(), (6200, 0.0036, 1))

    def test_nonflat_poll_keeps_first_fill_not_average_price(self):
        self.env.pending_position_before_fill()
        self.first_fill()
        self.env.poll(12400)
        self.assertEqual(self.m.stop_loss_entry_price, 0.0036)
        self.assertEqual(self.m.projected_entry_price(), 0.0036)


class FastStopLossTests(unittest.TestCase):
    def setUp(self):
        self.env = fixtures.DStrategyTests()
        self.env.setUp()
        self.m, self.ns, self.client = self.env.market, self.env.ns, self.env.client
        self.client.get_open_orders.return_value = []
        self.client.cancel_all_orders.return_value = {"data": {"cancelled_orders": []}}
        self.client.get_market_price.return_value = {
            "bid_x18": 3648000000000000, "ask_x18": 3671000000000000}
        self.client.get_position_size.return_value = 0

    def arm(self, side=1):
        self.env.enter(side * 6200, 0.003670)
        self.client.reset_mock()
        self.m.bid_resting.digest = "tp" if side < 0 else None
        self.m.ask_resting.digest = "tp" if side > 0 else None
        self.client.cancel_all_orders.return_value = {"data": {"cancelled_orders": [
            {"digest": "tp"}]}}
        exit_price = 0.003658 if side > 0 else 0.003682
        stop_price = 0.003670 * (1 - side * 30 / 10000)
        return self.m, side * 6200, 0.003670, stop_price, exit_price

    def close(self, trigger):
        return self.ns["_start_stop_loss_cooldown"]([self.m], trigger)

    def test_initial_sl_is_first_api_action_without_cancel_query_or_sleep_both_sides(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                trigger = self.arm(side)

                def accept(*args, **kwargs):
                    self.assertEqual(len(self.client.mock_calls), 1)
                    self.client.get_position_size.assert_not_called()
                    self.client.get_market_price.assert_not_called()
                    self.client.cancel_all_orders.assert_not_called()
                    self.client.get_open_orders.assert_not_called()
                    self.ns["time"].sleep.assert_not_called()
                    self.assertTrue(kwargs["reduce_only"])
                    self.assertEqual(args[3], side < 0)
                    self.assertAlmostEqual(args[1], trigger[4] * (1 + .01 if side < 0 else 1 - .01))
                    self.assertTrue(self.ns["_stop_loss_active"])
                    self.env.fire()  # Existing SL state continues blocking ordinary entries.
                    return {"data": {"digest": "sl"}}

                self.client.place_ioc_order.side_effect = accept
                self.assertTrue(self.close(trigger))
                self.client.place_ioc_order.assert_called_once()
                self.assertEqual(self.client.mock_calls[0][0], "place_ioc_order")
                self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
                self.assertFalse(self.ns["_shutdown_requested"])
                self.assertEqual(self.ns["_stop_loss_cooldown_until"],
                                 1000 + self.env.config.STOP_LOSS_COOLDOWN_SEC)

    def test_tp_fill_before_sl_is_expected_flat_not_a_shutdown(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                trigger = self.arm(side)
                self.client.place_ioc_order.side_effect = RuntimeError(
                    '{"error_code":2064,"error":"Reduce only order increases position"}')
                self.assertTrue(self.close(trigger))
                self.client.place_ioc_order.assert_called_once()
                self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
                self.m.kill_switch.report_action_failure.assert_not_called()
                self.assertFalse(self.ns["_shutdown_requested"])

    def test_partial_close_retries_remainder_before_tp_cleanup_with_reduce_only_both_sides(self):
        for side in (1, -1):
            with self.subTest(side=side):
                self.setUp()
                trigger = self.arm(side)
                venue_position = side * 6200
                executed = []

                def venue_close(product_id, price, requested, is_buy, **kwargs):
                    nonlocal venue_position
                    self.assertTrue(kwargs["reduce_only"])
                    self.assertEqual(is_buy, side < 0)
                    self.client.cancel_all_orders.assert_not_called()
                    capacity = 4200 if not executed else 100000
                    amount = min(abs(venue_position), requested, capacity)
                    venue_position -= side * amount
                    executed.append(amount)
                    self.assertGreaterEqual(side * venue_position, 0)
                    # Order acceptance must not prematurely clear the SL anchor.
                    self.assertEqual(self.m.stop_loss_entry_price, 0.003670)
                    return {"data": {"digest": "sl"}}

                self.client.place_ioc_order.side_effect = venue_close
                self.client.get_position_size.side_effect = lambda product_id: venue_position
                self.assertTrue(self.close(trigger))
                self.assertEqual(executed, [4200, 2000])
                self.assertEqual(venue_position, 0)
                self.assertEqual(self.client.place_ioc_order.call_count, 2)
                logs = [c.args[0] for c in self.ns["logger"].warning.call_args_list]
                second, = [s for s in logs if "stop-loss reduce-only IOC" in s and "attempt=2" in s]
                self.assertIn("remaining=2000.000000", second)
                self.assertIn("slippage_bps=200", second)
                self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))

    def test_acceptance_without_full_fill_keeps_retrying_past_old_shutdown_attempt_limit(self):
        trigger = self.arm()
        self.client.get_position_size.side_effect = [6200] * 6 + [0]
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.assertEqual(self.client.place_ioc_order.call_count, 7)
        self.assertGreater(self.client.place_ioc_order.call_count, self.env.config.SHUTDOWN_MAX_ATTEMPTS)
        logs = [c.args[0] for c in self.ns["logger"].warning.call_args_list]
        for attempt, allowance in enumerate((100, 200, 400, 500, 500, 500, 500), 1):
            self.assertTrue(any(f"attempt={attempt} " in s and f"slippage_bps={allowance} " in s
                                for s in logs))
        self.client.cancel_all_orders.assert_not_called()
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_ioc_no_cross_rejection_retries_protective_close_then_verifies_flat(self):
        trigger = self.arm()
        self.client.place_ioc_order.side_effect = [
            RuntimeError('{"status":"failure","error_code":2056,"request_type":"execute_place_order"}'),
            {"data": {"digest": "sl"}}]
        self.client.get_position_size.side_effect = [6200, 0]
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.assertEqual(self.client.place_ioc_order.call_count, 2)
        self.assertFalse(self.ns["_shutdown_requested"])
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))

    def test_uncertain_close_response_is_resolved_by_inventory_not_double_close(self):
        trigger = self.arm()
        self.client.place_ioc_order.side_effect = TimeoutError("response lost after execution")
        self.assertTrue(self.close(trigger))
        self.client.place_ioc_order.assert_called_once()
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_inventory_and_quote_failures_do_not_suppress_the_next_protective_attempt(self):
        trigger = self.arm()
        self.client.get_position_size.side_effect = [TimeoutError("inventory delayed"), 0]
        self.client.get_market_price.side_effect = TimeoutError("quote delayed")
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.assertEqual(self.client.place_ioc_order.call_count, 2)
        first, second = self.client.place_ioc_order.call_args_list
        self.assertAlmostEqual(first.args[1], trigger[4] * .99)
        self.assertAlmostEqual(second.args[1], trigger[4] * .98)
        self.assertTrue(all(c.kwargs["reduce_only"] for c in (first, second)))
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_ordinary_rate_pause_does_not_delay_first_sl_submission(self):
        trigger = self.arm()
        self.ns["_rate_limit_until"] = 1001
        self.ns["_wait_for_rate_limit_pause"] = Mock()
        def accept(*args, **kwargs):
            self.ns["_wait_for_rate_limit_pause"].assert_not_called()
            self.ns["time"].sleep.assert_not_called()
            return {"data": {"digest": "sl"}}
        self.client.place_ioc_order.side_effect = accept
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))

    def test_429_backoff_applies_between_retries_after_first_submission(self):
        trigger = self.arm()
        self.client.place_ioc_order.side_effect = [RuntimeError("status code 429"),
                                                 {"data": {"digest": "sl"}}]
        self.client.get_position_size.side_effect = [6200, 0]
        def advance(seconds):
            self.ns["time"].time.return_value += seconds
            self.ns["time"].monotonic.return_value += seconds
        self.ns["time"].sleep.side_effect = advance
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.assertEqual(self.client.place_ioc_order.call_count, 2)
        self.assertGreaterEqual(self.ns["time"].monotonic(), 1001)
        self.assertFalse(self.ns["_shutdown_requested"])

    def test_verified_flat_rejects_inflight_poll_and_delayed_entry_fill_during_tp_cleanup(self):
        trigger = self.arm()
        old_digest = self.m.entry_order_digest
        self.ns["time"].monotonic.return_value = 1002
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.env.poll(6200, started=1001)
        self.assertFalse(self.m.apply_fill(6200, .003670, old_digest, first_fill=True))
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
        self.assertIsNone(self.env.tp())

    def test_failed_tp_cleanup_cannot_prevent_initial_close_or_restart_entries(self):
        trigger = self.arm()
        self.ns["_cancel_and_verify_all_orders"] = Mock(return_value=False)
        self.assertFalse(self.close(trigger))
        self.client.place_ioc_order.assert_called_once()
        self.assertEqual(self.m.stop_loss_snapshot(), (0, None, 0))
        self.assertTrue(self.ns["_shutdown_requested"])
        self.env.fire()
        self.client.place_ioc_order.assert_called_once()

    def test_ctrl_c_can_interrupt_unverified_close_without_declaring_flat(self):
        trigger = self.arm()
        def uncertain(*args, **kwargs):
            self.ns["_shutdown_requested"] = True
            raise TimeoutError("disconnected")
        self.client.place_ioc_order.side_effect = uncertain
        self.client.get_position_size.return_value = 6200
        self.assertFalse(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.client.place_ioc_order.assert_called_once()
        self.assertEqual(self.m.stop_loss_entry_price, .003670)

    def test_opposite_inventory_is_reported_without_changing_close_direction(self):
        trigger = self.arm()
        self.client.get_position_size.return_value = -6200
        self.assertFalse(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        self.client.place_ioc_order.assert_called_once()
        self.assertFalse(self.client.place_ioc_order.call_args.args[3])
        self.ns["logger"].critical.assert_called_once()

    def test_main_checks_sl_before_waiting_for_ordinary_order_rate_pause(self):
        trigger = self.arm()
        self.ns["_rate_limit_until"] = 1001
        self.ns["_triggered_stop_loss"] = Mock(return_value=trigger)
        self.run_main_iteration_until_cooldown()
        self.assertEqual(self.client.mock_calls[0][0], "place_ioc_order")

    def run_main_iteration_until_cooldown(self):
        # Execute the actual main loop in isolation, with offline fixtures.
        # This checks behavior rather than importing main or opening log files.
        self.env.listener.get_new_fills = Mock(return_value=[])
        self.env.listener.wait_for_update = Mock()
        self.ns.update(markets=[self.m], markets_by_product={30: self.m},
                       listener=self.env.listener, binance_listener=self.env.binance)
        def finish(*args):
            self.ns["_shutdown_requested"] = True
            return True
        self.ns["_finish_stop_loss_cooldown"] = Mock(side_effect=finish)
        def after_first_submission_only(seconds):
            self.assertGreater(self.client.place_ioc_order.call_count, 0,
                               "Main slept before submitting a triggered SL")
            self.ns["time"].time.return_value += seconds
            self.ns["time"].monotonic.return_value += seconds
        self.ns["time"].sleep.side_effect = after_first_submission_only
        path = Path(__file__).with_name("main.py")
        main = next(n for n in ast.parse(path.read_text()).body
                    if isinstance(n, ast.FunctionDef) and n.name == "main")
        loop = next(n for n in ast.walk(main) if isinstance(n, ast.While)
                    and any(isinstance(x, ast.Call) and isinstance(x.func, ast.Name)
                            and x.func.id == "_triggered_stop_loss" for x in ast.walk(n)))
        isolated_loop = ast.fix_missing_locations(ast.Module(body=[loop], type_ignores=[]))
        exec(compile(isolated_loop, str(path), "exec"), self.ns)

    def test_price_event_wakes_sl_checker_during_ordinary_order_rate_pause(self):
        trigger = self.arm()
        self.ns["_rate_limit_until"] = 1001
        self.ns["_triggered_stop_loss"] = Mock(side_effect=[None, trigger])
        self.run_main_iteration_until_cooldown()
        self.env.listener.wait_for_update.assert_called_once_with(1.0)
        self.assertEqual(self.client.mock_calls[0][0], "place_ioc_order")

    def test_tp_already_removed_is_cleaned_up_without_spurious_shutdown(self):
        trigger = self.arm()
        self.client.cancel_all_orders.return_value = {"data": {"cancelled_orders": []}}
        self.client.cancel_order.side_effect = RuntimeError("order no longer exists")
        self.assertTrue(self.close(trigger))
        self.client.place_ioc_order.assert_called_once()
        self.assertFalse(self.ns["_shutdown_requested"])
        self.m.kill_switch.report_action_failure.assert_not_called()

    def test_submission_log_records_reference_allowance_and_request_timing(self):
        trigger = self.arm()
        self.assertTrue(self.ns["_close_stop_loss_position"](self.m, trigger[1], trigger[4]))
        logs = [c.args[0] for c in self.ns["logger"].warning.call_args_list]
        message, = [s for s in logs if "stop-loss reduce-only IOC" in s]
        for text in ("reference=0.003658", "slippage_bps=100", "attempt=1",
                     "submitted_at_ms=1000000", "response_ms=", "digest=test-digest"):
            self.assertIn(text, message)


if __name__ == "__main__":
    unittest.main()
