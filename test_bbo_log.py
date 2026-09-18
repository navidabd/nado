"""Offline BBO storage tests; write only inside temporary test directories."""

import csv
import gzip
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bbo_log import BboRecorder


class BboLogTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory(prefix="nado-bbo-test-")
        self.addCleanup(self.directory.cleanup)
        self.path = Path(self.directory.name) / "nado_bbo.csv"
        self.recorder = BboRecorder(str(self.path), 4096, 3, 1.0)
        self.addCleanup(self.recorder.close)

    def rows(self, path=None):
        with (path or self.path).open(newline="", encoding="ascii") as stream:
            return list(csv.DictReader(stream))

    def test_no_file_until_first_observation(self):
        self.assertFalse(self.path.exists())

    def test_timestamp_price_precision_and_header(self):
        bid, ask = 0.003600123456789, 0.003601987654321
        exchange_ns, received_ns = 1750000000000123456, 1750000000120987654
        self.recorder.record(30, (bid, ask), 1750000000.125, "N", exchange_ns, received_ns)
        row = self.rows()[0]
        self.assertEqual(row["timestamp_ms"], "1750000000125")
        self.assertEqual(row["product_id"], "30")
        self.assertEqual(float(row["bid"]), bid)
        self.assertEqual(float(row["ask"]), ask)
        self.assertEqual(row["mode"], "N")
        self.assertEqual(int(row["exchange_timestamp_ns"]), exchange_ns)
        self.assertEqual(int(row["received_timestamp_ns"]), received_ns)

    def test_unknown_timestamps_are_blank_not_fabricated(self):
        self.recorder.record(30, (0.0036, 0.003601), 1000, "N")
        self.recorder.record(30, None, 1000.001, "N")
        for row in self.rows():
            self.assertEqual(row["exchange_timestamp_ns"], "")
            self.assertEqual(row["received_timestamp_ns"], "")

    def test_heartbeat_keeps_original_event_and_receipt_times_for_latency(self):
        exchange_ns, received_ns = 998000000000, 999000000000
        self.recorder.record(30, (0.0036, 0.003601), 1000, "N", exchange_ns, received_ns)
        self.recorder.record(30, (0.0036, 0.003601), 1001, "N", exchange_ns, received_ns)
        rows = self.rows()
        self.assertEqual([r["timestamp_ms"] for r in rows], ["1000000", "1001000"])
        for row in rows:
            self.assertEqual(int(row["received_timestamp_ns"]) - int(row["exchange_timestamp_ns"]),
                             1000000000)

    def test_duplicate_quotes_are_suppressed_but_heartbeat_is_retained(self):
        self.assertTrue(self.recorder.record(30, (0.0036, 0.003601), 1000, "N"))
        for timestamp in (1000.001, 1000.1, 1000.999):
            self.assertFalse(self.recorder.record(30, (0.0036, 0.003601), timestamp, "N"))
        self.assertTrue(self.recorder.record(30, (0.0036, 0.003601), 1001, "N"))
        self.assertEqual(len(self.rows()), 2)

    def test_every_observed_change_is_kept_without_downsampling(self):
        for i in range(50):
            self.assertTrue(self.recorder.record(
                30, (0.0036 + i * 0.000001, 0.0037), 1000 + i * 0.001, "N"))
        self.assertEqual(len(self.rows()), 50)

    def test_modes_and_unavailable_data_are_immediate_changes(self):
        for timestamp, depth, mode in (
                (1000, (0.0036, 0.003601), "N"),
                (1000.001, (0.0036, 0.003601), "C"),
                (1000.002, None, "C"),
                (1000.003, (0.0036, 0.003601), "B"),
                (1000.004, (0.0036, 0.003601), "O")):
            self.assertTrue(self.recorder.record(30, depth, timestamp, mode))
        rows = self.rows()
        self.assertEqual([r["mode"] for r in rows], ["N", "C", "C", "B", "O"])
        self.assertEqual((rows[2]["bid"], rows[2]["ask"]), ("", ""))

    def test_each_product_has_its_own_heartbeat(self):
        self.recorder.record(30, (0.0036, 0.003601), 1000, "N")
        self.assertTrue(self.recorder.record(31, (0.0036, 0.003601), 1000, "N"))
        self.assertFalse(self.recorder.record(30, (0.0036, 0.003601), 1000.5, "N"))
        self.assertEqual(len(self.rows()), 2)

    def test_clock_rollback_does_not_silently_suppress_observations(self):
        self.recorder.record(30, (0.0036, 0.003601), 1000, "N")
        self.assertTrue(self.recorder.record(30, (0.0036, 0.003601), 999, "N"))
        self.assertEqual(len(self.rows()), 2)

    def test_restart_appends_without_duplicating_header(self):
        self.recorder.record(30, (0.0036, 0.003601), 1000, "N")
        self.recorder.close()
        other = BboRecorder(str(self.path), 4096, 3, 1.0)
        self.addCleanup(other.close)
        other.record(30, (0.0036, 0.003601), 1001, "N")
        self.assertEqual(len(self.rows()), 2)
        self.assertEqual(self.path.read_text().count("timestamp_ms"), 1)

    def test_failed_write_is_reported_and_does_not_suppress_retry(self):
        with patch.object(self.recorder.handler, "shouldRollover", side_effect=OSError("disk full")):
            with self.assertRaises(OSError):
                self.recorder.record(30, (0.0036, 0.003601), 1000, "N")
        self.assertTrue(self.recorder.record(30, (0.0036, 0.003601), 1000, "N"))
        self.assertEqual(len(self.rows()), 1)

    def test_rotation_is_compressed_bounded_and_readable(self):
        self.recorder.close()
        self.recorder = BboRecorder(str(self.path), 220, 3, 1.0)
        self.addCleanup(self.recorder.close)
        for i in range(100):
            self.recorder.record(30, (0.0036 + i * 0.000001, 0.0038), 1000 + i, "N")
        files = list(self.path.parent.iterdir())
        self.assertEqual(len(files), 4)  # one active + three retained chunks
        self.assertLessEqual(self.path.stat().st_size, 220)
        for index in range(1, 4):
            with gzip.open(str(self.path) + f".{index}.gz", "rt", encoding="ascii") as stream:
                rows = list(csv.DictReader(stream))
            self.assertTrue(rows)
            self.assertTrue(all(row["mode"] == "N" for row in rows))
        self.assertEqual(self.rows()[-1]["timestamp_ms"], "1099000")


if __name__ == "__main__":
    unittest.main()
