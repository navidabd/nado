"""Compact cycle-sampled BBO CSV, separate from strategy/execution logs.

Rows: timestamp_ms (Unix UTC), product_id, bid, ask, mode,
exchange_timestamp_ns, received_timestamp_ns (Unix UTC nanoseconds).
Modes: N=normal, C=stop-loss cooldown, B=other submission barrier.
Empty bid/ask mark unavailable data. Record every observed price/mode
change and otherwise a heartbeat; never infer quotes across data gaps.
Prices use float round-trip strings, not display-rounded prices.
"""

import gzip
import logging
from logging.handlers import RotatingFileHandler
import os
import shutil
import threading


class _CsvHandler(RotatingFileHandler):
    def handleError(self, record):
        # Let the cycle's guarded writer report failures once per minute,
        # rather than printing a traceback on every quote while disk is full.
        raise

    def _open(self):
        stream = super()._open()
        if stream.tell() == 0:
            stream.write("timestamp_ms,product_id,bid,ask,mode,"
                         "exchange_timestamp_ns,received_timestamp_ns\n")
            stream.flush()
        return stream


def _compress_rotated_log(source, destination):
    # Fast compression, only after the active file has been closed.
    with open(source, "rb") as incoming, gzip.open(destination, "wb", compresslevel=1) as outgoing:
        shutil.copyfileobj(incoming, outgoing)
    os.remove(source)


class BboRecorder:
    def __init__(self, filename, max_bytes, backup_count, heartbeat_sec=1.0):
        self.handler = _CsvHandler(filename, maxBytes=max_bytes,
                                   backupCount=backup_count, encoding="ascii", delay=True)
        self.handler.namer = lambda name: name + ".gz"
        self.handler.rotator = _compress_rotated_log
        self.handler.setFormatter(logging.Formatter("%(message)s"))
        self.logger = logging.Logger("nado_bbo", level=logging.INFO)
        self.logger.propagate = False
        self.logger.addHandler(self.handler)
        self.heartbeat_ms = heartbeat_sec * 1000
        self._last = {}
        self._lock = threading.Lock()

    def record(self, product_id, depth, timestamp, mode,
               exchange_timestamp_ns=None, received_timestamp_ns=None):
        timestamp_ms = int(timestamp * 1000)
        bid, ask = depth if depth is not None else (None, None)
        state = (bid, ask, mode)
        with self._lock:
            previous = self._last.get(product_id)
            if previous is not None:
                previous_state, previous_ms = previous
                if (state == previous_state and timestamp_ms >= previous_ms
                        and timestamp_ms - previous_ms < self.heartbeat_ms):
                    return False
            bid_text = repr(bid) if bid is not None else ""
            ask_text = repr(ask) if ask is not None else ""
            exchange_text = str(exchange_timestamp_ns) if exchange_timestamp_ns is not None else ""
            received_text = str(received_timestamp_ns) if received_timestamp_ns is not None else ""
            self.logger.info(f"{timestamp_ms},{product_id},{bid_text},{ask_text},{mode},"
                             f"{exchange_text},{received_text}")
            self._last[product_id] = (state, timestamp_ms)
            return True

    def close(self):
        with self._lock:
            self.handler.close()
