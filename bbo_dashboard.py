#!/usr/bin/env python3
"""Independent, local-only chart of existing Nado BBO logs.

No bot/config/SDK imports, exchange requests, wallet access, or bot changes.
Only the dashboard's own SQLite history is written. See BBO_DASHBOARD.md.
"""

import argparse
from contextlib import closing
import csv
import gzip
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import json
import logging
import math
import os
from pathlib import Path
import re
import sqlite3
import threading
import time
from urllib.parse import parse_qs, urlparse


ROOT = Path(__file__).resolve().parent
WEIGHTS = (0.50, 0.33, 0.17)
WINDOWS = ((1.0, 10.0, 60.0), (10.0, 100.0, 600.0), (60.0, 600.0, 3600.0))
SOURCE_RE = re.compile(r"^nado_bbo(?P<version>_v2)?\.csv(?:\.(?P<backup>\d+)\.gz)?$")
SERIES = ("mid", "current", "slow", "long")
LOG = logging.getLogger("bbo_dashboard")


class EmaState:
    """Time-based EMA of quote midpoints; same weights/math as core fair value."""

    def __init__(self, saved=None, gap_ms=10_000):
        saved = saved or {}
        self.last_ms = saved.get("last_ms")
        self.last_valid_ms = saved.get("last_valid_ms")
        self.values = saved.get("values")
        self.segment = saved.get("segment", 0)
        self.gap_ms = gap_ms
        self.rows = saved.get("rows", 0)
        self.invalid = saved.get("invalid", 0)

    def snapshot(self):
        return {name: getattr(self, name) for name in (
            "last_ms", "last_valid_ms", "values", "segment", "rows", "invalid"
        )}

    def observe(self, timestamp_ms, bid, ask):
        # Historical duplicates/re-read rotations must not advance the model twice.
        if self.last_ms is not None and timestamp_ms <= self.last_ms:
            return None
        self.last_ms = timestamp_ms
        self.rows += 1
        if (bid is None or ask is None or not math.isfinite(bid)
                or not math.isfinite(ask) or bid <= 0 or ask < bid):
            self.values = None
            self.invalid += 1
            return None
        mid = bid * 0.5 + ask * 0.5
        reset = (self.values is None or self.last_valid_ms is None
                 or timestamp_ms - self.last_valid_ms > self.gap_ms)
        if reset:
            self.segment += 1
            self.values = [[mid] * 3 for _ in WINDOWS]
        else:
            dt = (timestamp_ms - self.last_valid_ms) / 1000.0
            for values, windows in zip(self.values, WINDOWS):
                for index, half_life in enumerate(windows):
                    alpha = -math.expm1(-math.log(2.0) * dt / half_life)
                    values[index] += alpha * (mid - values[index])
        self.last_valid_ms = timestamp_ms
        blends = [sum(weight * value for weight, value in zip(WEIGHTS, values))
                  for values in self.values]
        # Model updates on EVERY logged observation, not just the chart samples.
        return (timestamp_ms // 1000, timestamp_ms, self.segment, mid, *blends)


class History:
    def __init__(self, filename, product_id=30, retention_days=30, gap_ms=10_000):
        self.filename = Path(filename)
        self.filename.parent.mkdir(parents=True, exist_ok=True)
        self.product_id = product_id
        self.retention_days = retention_days
        self.gap_ms = gap_ms
        self.db = sqlite3.connect(self.filename)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.execute("PRAGMA busy_timeout=3000")
        self.db.executescript("""
            CREATE TABLE IF NOT EXISTS points (
                second INTEGER PRIMARY KEY, timestamp_ms INTEGER NOT NULL,
                segment INTEGER NOT NULL, mid REAL NOT NULL,
                current REAL NOT NULL, slow REAL NOT NULL, long REAL NOT NULL
            );
            CREATE TABLE IF NOT EXISTS metadata (key TEXT PRIMARY KEY, value TEXT NOT NULL);
        """)
        signature = json.dumps([product_id, WEIGHTS, WINDOWS, gap_ms])
        old = self.db.execute("SELECT value FROM metadata WHERE key='model'").fetchone()
        if old and old[0] != signature:
            self.db.close()
            raise ValueError("History belongs to a different market/model; use another --history-dir.")
        self.db.execute("INSERT OR IGNORE INTO metadata VALUES ('model', ?)", (signature,))
        saved = self.db.execute("SELECT value FROM metadata WHERE key='state'").fetchone()
        self.model = EmaState(json.loads(saved[0]) if saved else None, gap_ms)
        self.pending = {}
        self.last_purge = 0.0
        self.db.commit()

    def ingest_line(self, line):
        try:
            row = next(csv.reader([line]))
            if len(row) < 5 or int(row[1]) != self.product_id:
                return
            timestamp_ms = int(row[0])
            if timestamp_ms <= 0:
                return
            bid = float(row[2]) if row[2] else None
            ask = float(row[3]) if row[3] else None
        except (ValueError, IndexError, csv.Error, StopIteration):
            return  # Headers, incomplete/malformed records, and other markets.
        point = self.model.observe(timestamp_ms, bid, ask)
        if point is not None:
            # One last observation per second keeps saved/browser history compact.
            self.pending[point[0]] = point

    def commit(self):
        with self.db:
            self.db.executemany("""
                INSERT INTO points VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(second) DO UPDATE SET
                    timestamp_ms=excluded.timestamp_ms, segment=excluded.segment,
                    mid=excluded.mid, current=excluded.current,
                    slow=excluded.slow, long=excluded.long
            """, self.pending.values())
            self.db.execute("INSERT OR REPLACE INTO metadata VALUES ('state', ?)",
                            (json.dumps(self.model.snapshot()),))
            if self.model.last_ms and time.monotonic() - self.last_purge > 3600:
                cutoff = self.model.last_ms // 1000 - self.retention_days * 86400
                self.db.execute("DELETE FROM points WHERE second < ?", (cutoff,))
                self.last_purge = time.monotonic()
        self.pending.clear()

    def close(self):
        self.commit()
        self.db.close()


class LogReader:
    """Incremental reads; source files are NEVER opened for writing or locked."""

    def __init__(self, log_dir, history):
        self.log_dir = Path(log_dir)
        self.history = history
        self.offsets = {}
        self.archives = set()

    def sources(self):
        found = []
        for path in self.log_dir.glob("nado_bbo*.csv*"):
            match = SOURCE_RE.fullmatch(path.name)
            if match and path.is_file():
                version = 2 if match["version"] else 1
                backup = int(match["backup"] or 0)
                found.append(((version, -backup), path))
        return [path for _, path in sorted(found)]

    def poll(self, stop=None):
        read = 0
        for path in self.sources():
            try:
                stat = path.stat()
                identity = (stat.st_dev, stat.st_ino)
                if path.suffix == ".gz":
                    signature = (*identity, stat.st_size, stat.st_mtime_ns)
                    if signature in self.archives:
                        continue
                    with gzip.open(path, "rt", encoding="ascii") as stream:
                        for line in stream:
                            self.history.ingest_line(line)
                            read += 1
                            if read % 10_000 == 0:
                                self.history.commit()
                                if stop and stop.is_set():
                                    return read
                    self.archives.add(signature)
                else:
                    previous = self.offsets.get(path)
                    offset = previous[1] if previous and previous[0] == identity else 0
                    if stat.st_size < offset:
                        offset = 0
                    with path.open("rb") as stream:
                        opened = os.fstat(stream.fileno())
                        identity = (opened.st_dev, opened.st_ino)
                        if previous is None or previous[0] != identity:
                            offset = 0
                        if offset:
                            # Detect copy-truncation or rapid inode reuse even if
                            # the replacement has already grown past the cursor.
                            anchor_start = max(0, offset - 128)
                            stream.seek(anchor_start)
                            if stream.read(offset - anchor_start) != previous[2]:
                                offset = 0
                        stream.seek(offset)
                        while True:
                            before = stream.tell()
                            line = stream.readline()
                            if not line or not line.endswith(b"\n"):
                                # Do not consume a row the bot has not finished writing.
                                stream.seek(before)
                                break
                            try:
                                self.history.ingest_line(line.decode("ascii"))
                            except UnicodeDecodeError:
                                pass
                            read += 1
                            if read % 10_000 == 0:
                                self.history.commit()
                                if stop and stop.is_set():
                                    break
                        offset = stream.tell()
                        anchor_start = max(0, offset - 128)
                        stream.seek(anchor_start)
                        anchor = stream.read(offset - anchor_start)
                        self.offsets[path] = (identity, offset, anchor)
            except FileNotFoundError:
                continue  # A bot rotation raced the directory listing; next poll retries.
            except (OSError, EOFError, UnicodeError) as exc:
                # Compression can still be in progress. Do not mark this archive done.
                LOG.warning("Will retry reading %s: %s", path.name, exc)
                break  # Preserve chronological order; don't skip into newer files yet.
            if stop and stop.is_set():
                break
        self.history.commit()
        return read


class Dashboard:
    def __init__(self, filename, product_id=30):
        self.filename = Path(filename)
        self.product_id = product_id
        self.phase = "Loading saved BBO logs"
        self.error = None

    def connect(self):
        # Each HTTP request has its own read-only connection; never share the writer.
        return sqlite3.connect(self.filename.resolve().as_uri() + "?mode=ro", uri=True,
                               timeout=2)

    def status(self):
        with closing(self.connect()) as db:
            first = db.execute("SELECT timestamp_ms FROM points ORDER BY second LIMIT 1").fetchone()
            last = db.execute("SELECT * FROM points ORDER BY second DESC LIMIT 1").fetchone()
            saved = db.execute("SELECT value FROM metadata WHERE key='state'").fetchone()
        return {"phase": self.phase, "error": self.error, "product_id": self.product_id,
                "first_ms": first[0] if first else None,
                "last_ms": last[1] if last else None,
                "latest": point_json(last) if last else None,
                "state": json.loads(saved[0]) if saved else None,
                "weights": WEIGHTS, "windows_seconds": WINDOWS}

    def history(self, start_ms, end_ms, limit=2500, distance_pair=None):
        if start_ms >= end_ms or limit < 32 or limit > 5000:
            raise ValueError("Use start < end and a point limit between 32 and 5000.")
        if distance_pair is not None and (
                len(distance_pair) != 2 or any(name not in SERIES for name in distance_pair)):
            raise ValueError("Distance pair must name two available chart series.")
        start, end = start_ms // 1000, end_ms // 1000
        with closing(self.connect()) as db:
            count = db.execute("SELECT COUNT(*) FROM points WHERE second BETWEEN ? AND ?",
                               (start, end)).fetchone()[0]
            if count <= limit:
                rows = db.execute("SELECT * FROM points WHERE second BETWEEN ? AND ? ORDER BY second",
                                  (start, end)).fetchall()
            else:
                # Retain first/last and each curve's extrema in each time bucket.
                # SQLite's single MIN/MAX aggregate selects the accompanying second
                # from a row attaining that extremum (ties may select either row).
                expressions = ["second", *SERIES]
                if distance_pair is not None:
                    a, b = distance_pair  # Whitelisted identifiers only, never arbitrary SQL.
                    expressions.append(f"(10000.0 * ({a} - {b}) / {b})")
                width = max(1, math.ceil((end - start + 1)
                                        / max(1, limit // (2 * len(expressions)))))
                chosen = set()
                for expression, aggregate in [(expression, operation)
                        for expression in expressions for operation in ("MIN", "MAX")]:
                    sql = (f"SELECT second, {aggregate}({expression}) FROM points "
                           "WHERE second BETWEEN ? AND ? GROUP BY (second - ?) / ?")
                    chosen.update(row[0] for row in db.execute(sql, (start, end, start, width)))
                # A bound of <=5000 identifiers keeps request memory/SQL bounded.
                placeholders = ",".join("?" for _ in chosen)
                rows = db.execute(f"SELECT * FROM points WHERE second IN ({placeholders}) ORDER BY second",
                                  tuple(chosen)).fetchall() if chosen else []
        return {"points": [point_json(row) for row in rows], "stored_points": count,
                "downsampled": count > limit, "start_ms": start_ms, "end_ms": end_ms,
                "distance_pair": distance_pair}


def point_json(row):
    return {"t": row[1], "segment": row[2], **dict(zip(SERIES, row[3:]))}


def make_handler(dashboard):
    html = (ROOT / "bbo_dashboard.html").read_bytes()

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            route = urlparse(self.path)
            try:
                if route.path == "/":
                    return self.respond(200, html, "text/html; charset=utf-8")
                if route.path == "/api/status":
                    result = dashboard.status()
                elif route.path == "/api/history":
                    args = parse_qs(route.query)
                    a, b = args.get("a", [None])[0], args.get("b", [None])[0]
                    pair = (a, b) if a is not None or b is not None else None
                    result = dashboard.history(int(args["start"][0]), int(args["end"][0]),
                                               int(args.get("limit", [2500])[0]), pair)
                elif route.path == "/favicon.ico":
                    return self.respond(204, b"", "image/x-icon")
                else:
                    return self.respond(404, b"Not found", "text/plain")
                self.respond(200, json.dumps(result, allow_nan=False).encode(), "application/json")
            except (ValueError, KeyError, IndexError):
                self.respond(400, b'{"error":"Invalid time range or parameters"}', "application/json")
            except sqlite3.Error:
                self.respond(503, b'{"error":"History temporarily unavailable; retry shortly"}',
                             "application/json")

        def respond(self, status, body, content_type):
            try:
                self.send_response(status)
                self.send_header("Content-Type", content_type)
                self.send_header("Content-Length", str(len(body)))
                self.send_header("Cache-Control", "no-store")
                self.send_header("X-Content-Type-Options", "nosniff")
                self.send_header("Content-Security-Policy", "default-src 'none'; script-src 'unsafe-inline'; "
                                 "style-src 'unsafe-inline'; connect-src 'self'; img-src 'self'")
                self.end_headers()
                self.wfile.write(body)
            except (BrokenPipeError, ConnectionResetError):
                pass

        def log_message(self, format, *args):
            pass  # Do not log every one-second browser refresh.

    return Handler


def collector(dashboard, args, stop):
    history = None
    try:
        history = History(dashboard.filename, args.product_id, args.retention_days,
                          int(args.gap_seconds * 1000))
        reader = LogReader(args.log_dir, history)
        while not stop.is_set():
            try:
                reader.poll(stop)
                dashboard.phase = "Reading BBO logs"
                dashboard.error = None
            except (OSError, sqlite3.Error) as exc:
                dashboard.error = str(exc)
                LOG.error("Dashboard collector: %s", exc)
            stop.wait(args.poll_seconds)
    except Exception as exc:
        dashboard.error = str(exc)
        LOG.exception("Dashboard collector stopped")
    finally:
        if history:
            history.close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--log-dir", type=Path, default=ROOT)
    parser.add_argument("--history-dir", type=Path, default=ROOT / ".bbo_dashboard")
    parser.add_argument("--port", type=int, default=8766)
    parser.add_argument("--product-id", type=int, default=30)
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    parser.add_argument("--retention-days", type=int, default=30)
    parser.add_argument("--gap-seconds", type=float, default=10.0)
    args = parser.parse_args(argv)
    if (not 1 <= args.port <= 65535 or not math.isfinite(args.poll_seconds)
            or args.poll_seconds < 0.5 or not 1 <= args.retention_days <= 365
            or not math.isfinite(args.gap_seconds) or args.gap_seconds < 1):
        parser.error("Invalid port, poll interval, retention (1–365 days), or gap threshold.")
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    # Lower only THIS process's CPU priority on Linux, never the trading bot's.
    if hasattr(os, "nice"):
        try:
            os.nice(10)
        except OSError:
            pass
    filename = args.history_dir / f"pump_bbo_{args.product_id}.sqlite3"
    # Initialize schema before serving; collector subsequently owns its connection.
    initial = History(filename, args.product_id, args.retention_days, int(args.gap_seconds * 1000))
    initial.close()
    dashboard = Dashboard(filename, args.product_id)
    server = ThreadingHTTPServer(("127.0.0.1", args.port), make_handler(dashboard))
    server.daemon_threads = True
    stop = threading.Event()
    worker = threading.Thread(target=collector, args=(dashboard, args, stop),
                              name="dashboard-log-reader", daemon=True)
    worker.start()
    LOG.info("Dashboard: http://127.0.0.1:%s (SSH tunnel required for laptop access)", args.port)
    LOG.info("Independent history: %s; retained %s days. Source logs are read-only.",
             filename, args.retention_days)
    try:
        server.serve_forever(poll_interval=0.5)
    except KeyboardInterrupt:
        pass
    finally:
        stop.set()
        server.server_close()
        worker.join(timeout=5)


if __name__ == "__main__":
    main()
