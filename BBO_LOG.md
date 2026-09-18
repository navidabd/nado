# Nado cycle BBO history

`nado_bbo_v2.csv` is independent of `trading.log`. The older five-column
`nado_bbo.csv` and its backups are preserved; new runs use the expanded file.
Each new CSV chunk has a header:

```text
timestamp_ms,product_id,bid,ask,mode,exchange_timestamp_ns,received_timestamp_ns
```

- `timestamp_ms`: local observation time, Unix milliseconds (UTC).
- `product_id`: Nado market ID; PUMP is 30.
- `bid`, `ask`: the exact float values read by the cycle, without display rounding.
- `mode`: `N` normal cycle, `C` stop-loss cooldown, `B` another submission barrier,
  `O` explicit observation-only startup (`TRADING_ENABLED=False`).
- Empty bid/ask means the listener returned unavailable data, not a zero price.
- `exchange_timestamp_ns`: the BBO event's original Unix UTC nanosecond timestamp.
  Empty for REST seeds or events without a valid exchange timestamp.
- `received_timestamp_ns`: local Unix UTC nanoseconds when the WebSocket message
  was delivered to our handler, before JSON parsing, or when REST seeded the BBO.
  Empty when market data is unavailable. Both timestamps belong to the exact
  price snapshot read by the cycle, even if another update arrives during logging.

Feed delivery delay in milliseconds is
`(received_timestamp_ns - exchange_timestamp_ns) / 1,000,000`.
Time from receipt to cycle observation is approximately
`timestamp_ms - received_timestamp_ns / 1,000,000` (cycle time has 1 ms resolution).
Heartbeat rows repeat the same event timestamps until another event arrives:
an old exchange timestamp on a quiet book does not itself indicate delivery delay.

Every observed quote or mode change is recorded immediately. Unchanged quotes
produce a one-second heartbeat instead of duplicate rows on every wake-up.
This is **cycle-sampled BBO**, not every WebSocket tick or order-book depth.
Shutdowns, protective cleanup, and other pauses can leave
timestamp gaps. Do not assume prices or fills during unobserved gaps.

The active CSV rotates at 4 MiB. The 14 most recent closed chunks are retained
as `nado_bbo_v2.csv.1.gz` (newest) through `.14.gz` (oldest), using fast gzip
compression. Retention is by chunk count, not days; the oldest chunk is removed
on rotation. Restarting appends to the current CSV. These files are git-ignored.

During the configured stop-loss cooldown, fair-value/whisper/edge calculations
continue, but normal order placement, replacement, and cancellation are blocked.
`trading.log` marks cycle snapshots `execution=COOLDOWN` and records
`COOLDOWN_SIGNAL` candidates, their size/limit/edge, rejection reason, and
millisecond timestamp. Signal appearance, disappearance, and side changes are
logged immediately; persistent signals are sampled at the existing snapshot
interval. These records are **not simulated fills or additional trades**.
The existing flat-position verification still runs before trading resumes.

With `TRADING_ENABLED=False`, the same feeds and full calculation/logging cycle
continue indefinitely, and the dashboard continues reading this BBO history.
`trading.log` marks snapshots `execution=OBSERVE` and records `OBSERVE_SIGNAL`
candidates (including size, limit, edges, and cached Phoenix allow/skip state).
Non-candidates and other entry barriers are logged too. These are sampled
hypothetical signals, not submitted orders, simulated fills, or executed trades.
No IOC reservation or taker execution cooldown is consumed by observation.

The switch is loaded at startup: set it in `config.py`, then restart the bot.
Editing that file does not toggle an already-running process. `True` retains
the existing strategy and protective SL/TP/cleanup behavior. `False` is strict
zero-order mode: no entries, exits, cancellations, replacements, or shutdown
cleanup orders. The SDK order wrappers have a second execution barrier before
client access or signing. Logging-only startup uses read-only account/order
queries to require flat configured markets and no open orders; it refuses to
start if those checks fail. Close positions/clear orders before using OFF and
do not open positions manually while OFF: it intentionally supplies no SL/TP
protection. The regular account polling, public feeds, Phoenix worker, and
research logs remain active; OFF does not mean zero read/API requests.
