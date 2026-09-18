# PUMP BBO / EMA dashboard

A separate browser chart reads existing `nado_bbo.csv`, `nado_bbo_v2.csv`, and
their numbered gzip backups. It never imports the bot, its config, the exchange
SDK, or a wallet. It makes **no exchange or external internet requests**, has no
paid dependencies/CDN, and never modifies the source logs or bot settings.

## Start it on the server

```bash
cd /home/ubuntu/navid/nado
venv/bin/python -B bbo_dashboard.py
```

For background operation, use a **separate** tmux session:

```bash
tmux new -s nado-chart
cd /home/ubuntu/navid/nado
venv/bin/python -B bbo_dashboard.py
```

Detach with `Ctrl+B`, then `D`. Stopping the dashboard does not stop the bot;
stopping the bot does not stop the dashboard (it simply reports paused BBO).

To keep collecting BBO without trading, set **`TRADING_ENABLED = False`** in
`config.py` and restart `main.py`. It will continue its existing Nado feed and
normal calculation/logging cycle, so this dashboard stays live without a second
Nado connection. Start logging-only mode only with flat configured markets and
no open exchange orders; the bot checks those conditions without order actions.
OFF deliberately sends no SL/TP, cancellations, or shutdown orders. The flag
is a startup setting, not a live browser switch. `TRADING_ENABLED = True` restores
normal trading on the next bot restart. See `BBO_LOG.md` for signal logging.

## Open it from your laptop

In a laptop terminal, leave this SSH tunnel running (use your usual SSH login):

```bash
ssh -N -L 8766:127.0.0.1:8766 ubuntu@YOUR_SERVER_IP
```

Open **http://127.0.0.1:8766** in your laptop browser. The server deliberately
binds only to `127.0.0.1`; do not expose an unauthenticated dashboard to the
internet or open firewall ports. All chart resources come from this local
dashboard, with no external chart library or analytics.

## Lines and controls

- Mid: `(bid + ask) / 2`.
- Current core EMA: half-lives **1 / 10 / 60 seconds**.
- Slower EMA: half-lives **10 / 100 / 600 seconds**.
- Long EMA: half-lives **60 / 600 / 3600 seconds**.

Each EMA line combines its terms using **50% / 33% / 17%** weights and
`alpha = 1 - exp(-ln(2) * elapsed_seconds / half_life_seconds)`. These are
half-lives in seconds, **not candles or standard EMA period lengths**. The
current line mirrors the core parameters at implementation time; the dashboard
does not automatically follow future edits to `config.py`.

Checkboxes hide/show each line independently and remember your choices in that
browser. Drag to scroll history; wheel or +/- buttons to zoom; hover for
prices/time; select a UTC range or a quick window. **Live** follows the newest
recorded BBO; dragging or choosing history pauses that following. Double-click
the chart to return live. Legend values are always the latest saved prices;
the hover tooltip shows prices at the selected historical point.

### Bps-distance panel

Below the price chart, select **A** and **B** from any of the four lines. The
oscillator shows the signed relative distance:

```text
distance_bps = (A - B) / B * 10,000
```

Positive means A is above B; negative means below. For example, A=101 and B=100
gives +100 bps. B is the reference denominator; swapping A/B changes both sign
and denominator. Selecting the same line twice gives zero. The default pair
is the **10/100/600-second EMA versus mid price**. Pair selections are remembered
in that browser and work even if either line is hidden on the main chart.

The panel shares the main chart's time range, pan/zoom, history/live mode, and
hover time. Drag or zoom either chart to move both. The numeric readout is the
latest saved distance; hover for the historical distance and both source prices.
A zero reference line separates positive and negative distances. This is only
the requested pairwise distance, **not the actual bot's executable taker edge**:
it does not include bid/ask execution spread, whisper, fees, or entry gates.
No trading threshold or strategy setting is changed or inferred.

Wider views preserve the selected bps distance's extrema in addition to the
price lines' extrema. Changing the pair recalculates immediately from browser
data and refreshes the history selection so ratio peaks aren't missed merely
because they weren't price peaks. No additional exchange requests are made.

After updating the dashboard files, **restart only `bbo_dashboard.py`**, then
refresh the browser. The trading bot does not need to restart. Existing saved
dashboard history remains compatible; the new panel computes from it.

## Accuracy, history, and overhead

The EMA models update on **every logged valid quote**, including cooldown rows.
Chart storage keeps the **last observation per second**. Wider chart views
preserve each line's extrema plus first/last points in time buckets; zooming
into shorter periods shows the stored one-second history. Intrasecond extremes
are not retained. Empty/crossed/non-finite quotes and gaps over 10 seconds
break the curves and restart their EMA warm-up; missing prices are not invented.
The longest EMA needs hours of uninterrupted data to shed startup influence.

These curves are reconstructed from cycle-sampled logs, which omit some
unchanged observations. They are **not the bot's exact live fair price** and do
not contain its Binance whisper adjustment. No August 31 BBO is invented: the
oldest available source observation sets initial coverage.

The dashboard saves its own history under `.bbo_dashboard/` in SQLite, preserving
it across browser/process restarts and subsequent rotation of the bot's logs.
It must keep running to capture logs before the bot deletes its oldest backups.
Already-persisted history is not re-ingested twice on a dashboard restart.
History defaults to **30 days**, measured from the newest recorded observation;
only the dashboard's own older chart points are removed. Source BBO/trading
logs are never deleted. SQLite reuses freed pages rather than shrinking files
after every cleanup.

The collector reads new CSV data once a second rather than reloading entire
logs. HTTP readers use separate read-only database connections. The dashboard
lowers **only its own** CPU priority on Linux. There is no extra work, API call,
or waiting inside the bot's execution cycle. CPU/disk are still shared, so
overhead is not literally zero; initial backfill and very wide history queries
can be more expensive than normal live updates.

Optional settings (standard library only; no package installation):

```bash
venv/bin/python -B bbo_dashboard.py --port 8766 --retention-days 30 --poll-seconds 1
```

`--log-dir`, `--history-dir`, `--product-id`, and `--gap-seconds` are also
available. Use a separate history directory for a different market/model/gap
setting; the dashboard refuses to mix incompatible saved histories. Configurable
gap settings affect the backend; the page's explanatory 10-second note describes
the default. Do not launch more than one dashboard writer against the same
history directory.
