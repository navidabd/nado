"""
Faithful port of the original kill switch
(crates/trader/kill_switch/src/lib.rs) - confirmed as part of the
original codebase's architecture (its own dedicated crate), not
something added during the Rust debugging session.

Only the action-failure half is ported. The original also has a
risk_reject_window mechanism tied to a separate risk-approval engine
this simplified strategy doesn't have an equivalent of - porting that
half would mean inventing a risk-approval step that never existed in
this Python version, which isn't "the same as the codebase" so much as
a new addition dressed up as one. Flagged here explicitly rather than
silently omitted.

Behavior: if `action_failure_threshold` order-action failures occur
within a rolling `action_failure_window_sec` window, the switch
latches permanently (no auto-recovery, matching the original) and
reports itself latched from then on for the rest of the process.

Made thread-safe in this pass: bulk-order confirmations now resolve
in a background thread pool (see main.py) instead of blocking the
main loop, so report_action_failure can be called concurrently from
multiple threads for the same market's kill switch. A lock around
the check-then-append-then-check-threshold sequence prevents a race
from letting two concurrent failures both slip past the threshold
check - a safety circuit breaker isn't the place to accept a benign
race "probably being fine."
"""

from collections import deque
import threading

import config


class KillSwitch:
    def __init__(self):
        self._window_sec = config.KILL_SWITCH_ACTION_FAILURE_WINDOW_SEC
        self._threshold = config.KILL_SWITCH_ACTION_FAILURE_THRESHOLD
        self._failures = deque()  # timestamps, oldest first
        self._latched = False
        self._latch_reason = None
        self._lock = threading.Lock()

    @property
    def is_latched(self) -> bool:
        return self._latched

    def report_action_failure(self, now: float, detail: str = ""):
        with self._lock:
            if self._latched:
                return
            self._failures.append(now)
            self._prune(now)
            if len(self._failures) >= self._threshold:
                self._latched = True
                self._latch_reason = (
                    f"action_failure_threshold ({self._threshold}) exceeded within "
                    f"{self._window_sec}s window (last: {detail})"
                )

    def report_action_success(self):
        """A success doesn't un-latch (matching the original - once
        latched, it stays latched for the process lifetime), but it's
        exposed in case a caller wants a hook here later."""
        return

    def _prune(self, now: float):
        cutoff = now - self._window_sec
        while self._failures and self._failures[0] < cutoff:
            self._failures.popleft()

    @property
    def latch_reason(self):
        return self._latch_reason