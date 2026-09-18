"""Offline transport/parser tests: no SDK initialization or network access."""
import ast
import copy
from decimal import Decimal
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock


def definitions(filename, names, namespace):
    path = Path(__file__).with_name(filename)
    tree = ast.parse(path.read_text())
    body = [n for n in tree.body if isinstance(n, (ast.ClassDef, ast.FunctionDef))
            and n.name in names]
    exec(compile(ast.fix_missing_locations(ast.Module(body=body, type_ignores=[])),
                 str(path), "exec"), namespace)
    return namespace


class RecoveryParserTests(unittest.TestCase):
    def setUp(self):
        self.requests = Mock()
        self.ns = definitions("nado_client.py",
                              {"_entry_first_fill_price", "get_entry_first_fill_price"},
                              {"Decimal": Decimal, "requests": self.requests,
                               "get_subaccount_hex": lambda: "test-account",
                               "get_client": lambda: SimpleNamespace(context=SimpleNamespace(
                                   indexer_client=SimpleNamespace(url="https://archive.invalid/v1")))})

    def match(self, side=1):
        # Actual incident quantities: sell 8300 @ .003700, fee .035.
        base = side * 8300 * 10**18
        return {"digest": "entry", "order": {"sender": "test-account",
                "priceX18": "3697000000000000"}, "base_filled": str(base),
                "quote_filled": str(-side * 30710000000000000000 - 35000000000000000),
                "fee": "35000000000000000", "builder_fee": "0",
                "cumulative_base_filled": str(base),
                "pre_balance": {"base": {"perp": {"product_id": 30,
                                "balance": {"amount": "0"}}}}}

    def parse(self, matches, side=1):
        return self.ns["_entry_first_fill_price"](
            {"matches": matches}, 30, "entry", side, "test-account")

    def test_actual_execution_price_not_ioc_limit_and_fee_removed_both_sides(self):
        for side in (1, -1):
            self.assertAlmostEqual(self.parse([self.match(side)], side), 0.0037)

    def test_later_partial_does_not_replace_first_fill(self):
        first = self.match()
        later = copy.deepcopy(first)
        later["cumulative_base_filled"] = str(2 * int(first["base_filled"]))
        later["quote_filled"] = "-99999999999999999999"
        self.assertIsNone(self.parse([later]))
        self.assertAlmostEqual(self.parse([later, first]), 0.0037)

    def test_unrelated_digest_side_account_product_and_preexisting_position_rejected(self):
        for field in ("digest", "side", "account", "product", "preexisting", "zero"):
            with self.subTest(field=field):
                match = self.match()
                if field == "digest":
                    match["digest"] = "other"
                elif field == "side":
                    match = self.match(-1)
                elif field == "account":
                    match["order"]["sender"] = "other"
                elif field == "product":
                    match["pre_balance"]["base"]["perp"]["product_id"] = 1
                elif field == "preexisting":
                    match["pre_balance"]["base"]["perp"]["balance"]["amount"] = "1"
                else:
                    match["base_filled"] = "0"
                self.assertIsNone(self.parse([match]))

    def test_single_bounded_request_no_sdk_model_data_loss(self):
        response = self.requests.post.return_value
        response.json.return_value = {"matches": [self.match(-1)]}
        self.assertAlmostEqual(self.ns["get_entry_first_fill_price"](30, "entry", -1), 0.0037)
        self.requests.post.assert_called_once_with(
            "https://archive.invalid/v1",
            json={"matches": {"subaccounts": ["test-account"], "product_ids": [30],
                              "isolated": False, "limit": 100}},
            headers={"Accept-Encoding": "gzip"}, timeout=(1.0, 2.0))
        response.raise_for_status.assert_called_once()

    def test_request_error_has_no_retry(self):
        self.requests.post.side_effect = TimeoutError("timeout")
        with self.assertRaises(TimeoutError):
            self.ns["get_entry_first_fill_price"](30, "entry", 1)
        self.requests.post.assert_called_once()


class BboTimestampTests(unittest.TestCase):
    def setUp(self):
        self.clock = SimpleNamespace(time_ns=Mock(return_value=1789586858298123456))
        ns = definitions("nado_ws.py", {"_from_x18", "NadoListener"},
                         {"threading": threading, "time": self.clock, "json": json, "X18": 10**18})
        self.listener = ns["NadoListener"]([30])
        self.listener._connected = True

    def event(self, timestamp="1789586856175123456"):
        return {"type": "best_bid_offer", "product_id": 30,
                "bid_price": "3594000000000000", "ask_price": "3595000000000000",
                "timestamp": timestamp}

    def test_exact_exchange_and_receipt_times_are_preserved_with_the_prices(self):
        self.listener._handle_message(json.dumps(self.event()))
        self.assertEqual(self.listener.get_best_bid_ask(30), (0.003594, 0.003595))
        self.assertEqual(self.listener.get_best_bid_ask_snapshot(30),
                         (0.003594, 0.003595, 1789586856175123456, 1789586858298123456))
        self.clock.time_ns.assert_called_once()
        self.assertTrue(self.listener._update_event.is_set())

    def test_snapshot_retains_matching_prices_and_times_when_another_update_arrives(self):
        self.listener._handle_bbo(self.event(), 1789586858298123456)
        snapshot = self.listener.get_best_bid_ask_snapshot(30)
        next_event = {**self.event("1789586859175123456"), "ask_price": "3596000000000000"}
        self.listener._handle_bbo(next_event, 1789586859298123456)
        self.assertEqual(snapshot, (0.003594, 0.003595, 1789586856175123456, 1789586858298123456))
        self.assertEqual(self.listener.get_best_bid_ask_snapshot(30),
                         (0.003594, 0.003596, 1789586859175123456, 1789586859298123456))

    def test_missing_or_invalid_exchange_time_does_not_block_price_updates(self):
        for timestamp in (None, "invalid", "0", "-1"):
            with self.subTest(timestamp=timestamp):
                self.listener._handle_bbo(self.event(timestamp))
                self.assertEqual(self.listener.get_best_bid_ask_snapshot(30),
                                 (0.003594, 0.003595, None, 1789586858298123456))

    def test_rest_seed_clears_previous_exchange_time_and_records_local_time(self):
        self.listener._handle_bbo(self.event())
        self.listener.seed_from_rest(30, 0.0036, 0.003601)
        self.assertEqual(self.listener.get_best_bid_ask_snapshot(30),
                         (0.0036, 0.003601, None, 1789586858298123456))

    def test_disconnected_or_unavailable_data_does_not_expose_old_metadata(self):
        self.assertIsNone(self.listener.get_best_bid_ask_snapshot(30))
        self.listener._handle_bbo(self.event())
        self.listener._connected = False
        self.assertIsNone(self.listener.get_best_bid_ask_snapshot(30))
        self.assertIsNone(self.listener.get_best_bid_ask(30))


class FillStreamTests(unittest.TestCase):
    def setUp(self):
        ns = definitions("nado_ws.py", {"_from_x18", "NadoListener"},
                         {"threading": threading, "time": time, "X18": 10**18})
        self.listener = ns["NadoListener"]([30])

    def event(self, filled=6200, remaining=0, original=6200, idx=1):
        return {"product_id": 30, "order_digest": "entry", "submission_idx": idx,
                "timestamp": "1789583395000000000", "filled_qty": str(filled * 10**18),
                "remaining_qty": str(remaining * 10**18), "original_qty": str(original * 10**18),
                "price": "3700000000000000", "is_bid": False, "is_taker": True,
                "fee": "35000000000000000"}

    def test_metadata_and_first_fill_preserved(self):
        event = self.event()
        self.listener._handle_fill(event)
        fill, = self.listener.get_new_fills()
        self.assertTrue(fill["first_fill"])
        self.assertEqual(fill["submission_idx"], 1)
        self.assertEqual(fill["timestamp"], event["timestamp"])
        self.assertEqual(fill["size"], 6200)

    def test_duplicate_does_not_repeat_in_queue(self):
        self.listener._handle_fill(self.event())
        self.listener.get_new_fills()
        self.listener._handle_fill(self.event())
        self.assertEqual(self.listener.get_new_fills(), [])

    def test_partial_fills_same_transaction_are_not_deduplicated(self):
        self.listener._handle_fill(self.event(3100, 3100))
        self.listener._handle_fill(self.event(3100, 0))
        fills = self.listener.get_new_fills()
        self.assertEqual(len(fills), 2)
        self.assertTrue(fills[0]["first_fill"])
        self.assertFalse(fills[1]["first_fill"])

    def test_signed_sell_quantities_use_exact_integer_progress(self):
        self.listener._handle_fill(self.event(-3100, -3100, -6200))
        fill, = self.listener.get_new_fills()
        self.assertTrue(fill["first_fill"])
        self.assertEqual(fill["size"], 3100)

    def test_missing_progress_does_not_guess_first_fill(self):
        event = self.event()
        del event["original_qty"]
        self.listener._handle_fill(event)
        fill, = self.listener.get_new_fills()
        self.assertFalse(fill["first_fill"])

    def test_dedup_memory_is_bounded(self):
        for idx in range(4100):
            self.listener._handle_fill(self.event(idx=idx))
            self.listener.get_new_fills()
        self.assertEqual(len(self.listener._seen_fills), 4096)


if __name__ == "__main__":
    unittest.main()
