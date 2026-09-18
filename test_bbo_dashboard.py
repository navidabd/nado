"""Offline dashboard tests. Only temporary files and a loopback HTTP server."""

import gzip
from http.server import ThreadingHTTPServer
import json
from contextlib import closing
from pathlib import Path
import tempfile
import threading
import unittest
import urllib.error
import urllib.request

from bbo_dashboard import Dashboard, EmaState, History, LogReader, WINDOWS, WEIGHTS, make_handler
from fair_value import EmaFairValue


START = 1_789_500_000_000
HEADER = "timestamp_ms,product_id,bid,ask,mode\n"
HEADER_V2 = HEADER.rstrip() + ",exchange_timestamp_ns,received_timestamp_ns\n"


def line(offset, bid="0.003", ask="0.003002", product=30, v2=False):
    result = f"{START + offset},{product},{bid},{ask},N"
    return result + (",1789500000000000000,1789500000000100000" if v2 else "") + "\n"


class MathTests(unittest.TestCase):
    def test_matches_existing_fair_value_for_all_three_speeds(self):
        state = EmaState()
        references = [EmaFairValue([(h, w, w) for h, w in zip(windows, WEIGHTS)])
                      for windows in WINDOWS]
        for offset, bid, ask in [(0, .003, .003002), (111, .003012, .003016),
                                 (777, .002991, .002993), (1739, .003009, .003011),
                                 (2201, .003005, .003009), (8301, .003006, .003008)]:
            point = state.observe(START + offset, bid, ask)
            for result, reference in zip(point[4:], references):
                reference.update(bid, ask, (START + offset) / 1000)
                # The original model uses floating-point wall-clock seconds;
                # log timestamps have only millisecond resolution.
                self.assertAlmostEqual(result, reference.fair_mid, delta=1e-12)

    def test_each_term_has_correct_second_half_life(self):
        for group, windows in enumerate(WINDOWS):
            for term, half_life in enumerate(windows):
                state = EmaState(gap_ms=10_000_000)
                state.observe(START, 100, 100)
                state.observe(START + int(half_life * 1000), 200, 200)
                self.assertAlmostEqual(state.values[group][term], 150)

    def test_weighted_combination_is_not_equal_weighted(self):
        state = EmaState()
        state.observe(START, 100, 100)
        point = state.observe(START + 1000, 200, 200)
        expected = sum(w * (100 + 100 * (1 - 2 ** (-1 / h)))
                       for w, h in zip(WEIGHTS, WINDOWS[0]))
        self.assertAlmostEqual(point[4], expected)
        self.assertGreater(point[4], sum(state.values[0]) / 3)

    def test_duplicates_and_out_of_order_rows_do_not_rewind(self):
        state = EmaState()
        first = state.observe(START, 100, 101)
        self.assertIsNone(state.observe(START, 200, 201))
        self.assertIsNone(state.observe(START - 1, 200, 201))
        self.assertEqual(state.last_ms, START)
        self.assertEqual(state.rows, 1)
        self.assertEqual(first[3], 100.5)

    def test_unavailable_crossed_nonfinite_and_negative_prices_break_curve(self):
        for bid, ask in [(None, None), (100, 99), (float("nan"), 100),
                         (100, float("inf")), (-1, 2), (0, 0)]:
            state = EmaState()
            first = state.observe(START, 100, 101)
            self.assertIsNone(state.observe(START + 1000, bid, ask))
            next_point = state.observe(START + 2000, 200, 201)
            self.assertNotEqual(first[2], next_point[2])
            self.assertEqual(next_point[3:], (200.5, 200.5, 200.5, 200.5))

    def test_gap_reseeds_without_inventing_prices(self):
        state = EmaState()
        first = state.observe(START, 100, 100)
        second = state.observe(START + 10_001, 200, 200)
        self.assertEqual(second[2], first[2] + 1)
        self.assertEqual(second[3:], (200, 200, 200, 200))


class FileTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="test-bbo-dashboard-")
        self.root = Path(self.temp.name)
        self.filename = self.root / "history" / "test.sqlite3"
        self.history = History(self.filename)
        self.reader = LogReader(self.root, self.history)

    def tearDown(self):
        self.history.close()
        self.temp.cleanup()

    def test_loads_old_and_new_logs_in_chronological_order(self):
        with gzip.open(self.root / "nado_bbo.csv.2.gz", "wt") as stream:
            stream.write(HEADER + line(0))
        with gzip.open(self.root / "nado_bbo.csv.1.gz", "wt") as stream:
            stream.write(HEADER + line(1000))
        (self.root / "nado_bbo.csv").write_text(HEADER + line(2000))
        with gzip.open(self.root / "nado_bbo_v2.csv.1.gz", "wt") as stream:
            stream.write(HEADER_V2 + line(3000, v2=True))
        (self.root / "nado_bbo_v2.csv").write_text(HEADER_V2 + line(4000, v2=True))
        (self.root / "trading.log").write_text("This file must never be parsed\n")
        self.reader.poll()
        self.assertEqual(self.history.model.rows, 5)
        self.assertEqual(self.history.db.execute("SELECT COUNT(*) FROM points").fetchone()[0], 5)
        self.assertEqual(self.reader.poll(), 0)

    def test_partial_append_is_deferred_and_sources_unchanged(self):
        source = self.root / "nado_bbo_v2.csv"
        complete = HEADER_V2 + line(0, v2=True)
        partial = line(1000, v2=True)[:-1]
        source.write_text(complete + partial)
        contents = source.read_bytes()
        self.reader.poll()
        self.assertEqual(source.read_bytes(), contents)
        self.assertEqual(self.history.model.rows, 1)
        with source.open("a") as stream:
            stream.write("\n")
        self.reader.poll()
        self.assertEqual(self.history.model.rows, 2)

    def test_rotations_do_not_lose_new_rows_or_duplicate_old_rows(self):
        source = self.root / "nado_bbo_v2.csv"
        source.write_text(HEADER_V2 + line(0, v2=True))
        self.reader.poll()
        with source.open("a") as stream:
            stream.write(line(1000, v2=True))  # Unread row just before rotation.
        with gzip.open(self.root / "nado_bbo_v2.csv.1.gz", "wb") as stream:
            stream.write(source.read_bytes())
        source.unlink()
        source.write_text(HEADER_V2 + line(2000, v2=True))
        self.reader.poll()
        self.assertEqual(self.history.model.rows, 3)
        self.assertEqual(self.history.db.execute("SELECT COUNT(*) FROM points").fetchone()[0], 3)

    def test_restarts_restore_ema_state_and_keep_retained_history(self):
        source = self.root / "nado_bbo_v2.csv"
        source.write_text(HEADER_V2 + line(0) + line(500, ".00302", ".003022"))
        self.reader.poll()
        saved = self.history.model.snapshot()
        self.history.close()
        self.history = History(self.filename)
        self.reader = LogReader(self.root, self.history)
        self.reader.poll()
        self.assertEqual(self.history.model.snapshot(), saved)
        with source.open("a") as stream:
            stream.write(line(1000, ".00304", ".003042"))
        self.reader.poll()
        reference = EmaState(saved)
        expected = reference.observe(START + 1000, .00304, .003042)
        actual = self.history.db.execute("SELECT * FROM points ORDER BY second DESC LIMIT 1").fetchone()
        self.assertEqual(actual, expected)

    def test_copy_truncated_file_larger_than_old_cursor_is_reread(self):
        source = self.root / "nado_bbo_v2.csv"
        source.write_text(HEADER_V2 + line(0, v2=True))
        self.reader.poll()
        # Same inode, truncated and rewritten with more bytes than before.
        source.write_text(HEADER_V2 + line(1000, v2=True) + line(2000, v2=True))
        self.reader.poll()
        self.assertEqual(self.history.model.rows, 3)
        self.assertEqual(self.history.db.execute("SELECT COUNT(*) FROM points").fetchone()[0], 3)

    def test_calculates_all_subsecond_rows_but_stores_last_per_second(self):
        for offset in [0, 10, 100, 999, 1000]:
            self.history.ingest_line(line(offset, .003 + offset * .00000001,
                                          .003002 + offset * .00000001))
        self.history.commit()
        rows = self.history.db.execute("SELECT * FROM points ORDER BY second").fetchall()
        self.assertEqual(self.history.model.rows, 5)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][1], START + 999)

    def test_ignores_malformed_headers_and_other_markets(self):
        for text in [HEADER, "bad data\n", line(0, product=31), line(0, "oops"),
                     "-1,30,.003,.003002,N\n"]:
            self.history.ingest_line(text)
        self.assertEqual(self.history.model.rows, 0)

    def test_refuses_different_model_in_same_history(self):
        with self.assertRaisesRegex(ValueError, "different market/model"):
            History(self.filename, product_id=31)
        with self.assertRaisesRegex(ValueError, "different market/model"):
            History(self.filename, gap_ms=20_000)

    def test_retention_only_removes_dashboard_points(self):
        source = self.root / "nado_bbo.csv"
        content = HEADER + line(0) + line(31 * 86400000)
        source.write_text(content)
        self.reader.poll()
        self.assertEqual(source.read_text(), content)
        self.assertEqual(self.history.db.execute("SELECT COUNT(*) FROM points").fetchone()[0], 1)


class ApiTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory(prefix="test-bbo-dashboard-api-")
        self.root = Path(self.temp.name)
        self.history = History(self.root / "test.sqlite3")
        self.dashboard = Dashboard(self.history.filename)

    def tearDown(self):
        self.history.close()
        self.temp.cleanup()

    def test_empty_status_and_range(self):
        self.assertIsNone(self.dashboard.status()["latest"])
        self.assertEqual(self.dashboard.history(START, START + 1000)["points"], [])

    def test_status_and_exact_history(self):
        self.history.ingest_line(line(0))
        self.history.ingest_line(line(1000))
        self.history.commit()
        status = self.dashboard.status()
        self.assertEqual(status["first_ms"], START)
        self.assertEqual(status["last_ms"], START + 1000)
        self.assertEqual(status["latest"]["mid"], .003001)
        result = self.dashboard.history(START, START + 2000)
        self.assertEqual(result["stored_points"], 2)
        self.assertFalse(result["downsampled"])

    def test_downsampling_bound_order_and_all_series_extrema(self):
        # Insert synthetic curves with extremes at different timestamps.
        for index in range(1000):
            values = [10.0, 20.0, 30.0, 40.0]
            for curve in range(4):
                if index == 510 + curve: values[curve] = -100 - curve
                if index == 520 + curve: values[curve] = 100 + curve
            self.history.db.execute("INSERT INTO points VALUES (?, ?, 1, ?, ?, ?, ?)",
                                    (START // 1000 + index, START + index * 1000, *values))
        self.history.db.commit()
        result = self.dashboard.history(START, START + 1000000, limit=100)
        self.assertTrue(result["downsampled"])
        self.assertLessEqual(len(result["points"]), 100)
        times = [p["t"] for p in result["points"]]
        self.assertEqual(times, sorted(set(times)))
        for curve, name in enumerate(("mid", "current", "slow", "long")):
            self.assertEqual(min(p[name] for p in result["points"]), -100 - curve)
            self.assertEqual(max(p[name] for p in result["points"]), 100 + curve)

    def test_invalid_ranges_and_limits(self):
        for args in [(START, START), (START + 1, START), (START, START + 1, 1),
                     (START, START + 1, 5001)]:
            with self.assertRaises(ValueError):
                self.dashboard.history(*args)

    def test_distance_pair_is_validated_and_all_combinations_work(self):
        self.history.ingest_line(line(0))
        self.history.commit()
        names = ("mid", "current", "slow", "long")
        for a in names:
            for b in names:
                result = self.dashboard.history(START, START + 1000, distance_pair=(a, b))
                self.assertEqual(result["distance_pair"], (a, b))
                self.assertEqual(len(result["points"]), 1)
        for pair in [("mid", None), ("bad", "mid"), ("mid",),
                     ("mid", "mid); DELETE FROM points; --")]:
            with self.assertRaises(ValueError):
                self.dashboard.history(START, START + 1000, distance_pair=pair)
        self.assertEqual(self.history.db.execute("SELECT COUNT(*) FROM points").fetchone()[0], 1)

    def test_wide_history_retains_bps_extremes_not_just_price_extremes(self):
        specials = {510: (90, 90), 520: (110, 110), 530: (100, 90),
                    540: (100, 110), 550: (95, 109), 560: (105, 91)}
        for index in range(1000):
            mid, current = specials.get(index, (100, 100))
            self.history.db.execute("INSERT INTO points VALUES (?, ?, 1, ?, ?, 100, 100)",
                                    (START // 1000 + index, START + index * 1000, mid, current))
        self.history.db.commit()
        baseline = self.dashboard.history(START, START + 1000000, limit=100)
        self.assertNotIn(START + 550000, [p["t"] for p in baseline["points"]])
        result = self.dashboard.history(START, START + 1000000, limit=100,
                                        distance_pair=("current", "mid"))
        times = [p["t"] for p in result["points"]]
        self.assertIn(START + 550000, times)
        self.assertIn(START + 560000, times)
        self.assertLessEqual(len(times), 100)
        for limit in (32, 99, 101, 999):
            points = self.dashboard.history(START, START + 1000000, limit=limit,
                                            distance_pair=("slow", "long"))["points"]
            self.assertLessEqual(len(points), limit)

    def test_query_connections_are_read_only(self):
        with closing(self.dashboard.connect()) as db:
            with self.assertRaisesRegex(Exception, "readonly"):
                db.execute("DELETE FROM points")

    def test_loopback_http_serves_ui_api_and_errors(self):
        server = ThreadingHTTPServer(("127.0.0.1", 0), make_handler(self.dashboard))
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        base = f"http://127.0.0.1:{server.server_port}"
        try:
            with urllib.request.urlopen(base + "/", timeout=3) as response:
                html = response.read().decode()
                self.assertEqual(response.status, 200)
                self.assertEqual(html.count('type="checkbox"'), 4)
                self.assertIn("default-src 'none'", response.headers["Content-Security-Policy"])
            with urllib.request.urlopen(base + "/api/status", timeout=3) as response:
                self.assertEqual(json.load(response)["product_id"], 30)
            with urllib.request.urlopen(base + f"/api/history?start={START}&end={START+1000}&a=slow&b=mid",
                                        timeout=3) as response:
                self.assertEqual(json.load(response)["distance_pair"], ["slow", "mid"])
            for path, expected in [("/api/history?start=bad&end=1", 400),
                                   (f"/api/history?start={START}&end={START+1000}&a=mid", 400),
                                   (f"/api/history?start={START}&end={START+1000}&a=other&b=mid", 400),
                                   ("/../config.py", 404), ("/missing", 404)]:
                with self.assertRaises(urllib.error.HTTPError) as error:
                    urllib.request.urlopen(base + path, timeout=3)
                self.assertEqual(error.exception.code, expected)
                error.exception.close()
        finally:
            server.shutdown()
            server.server_close()
            thread.join(timeout=3)


if __name__ == "__main__":
    unittest.main()
