"""
All credentials and tunable strategy parameters live here, in one place.
Nothing else in this project should hardcode a number - if you want to
change how the strategy behaves, this is the only file you should need
to touch.

VENUE: Nado (Ink L2), replacing Decibel (Aptos). Every strategy/logic
value below is copied unchanged from the Decibel config, exactly as
requested - only credentials, endpoints, and the market list changed.
Starting with PUMP only, per request - other coins can be re-added the
same way they were on Decibel (uncomment + fill in).
"""

import os

# --- Credentials (Ink mainnet) ---
PRIVATE_KEY_HEX = os.environ.get("NADO_PRIVATE_KEY_HEX")
WALLET_ADDRESS = "0x7F59BD861eE66718460eCDC88d1C77E97eE9A644"
SUBACCOUNT_NAME = "default"  # Nado's default subaccount name - matches what you already funded

# --- Network: Ink mainnet ---
# CHAIN_ID confirmed from Nado's own docs (Mainnet: 57073, Testnet: 763373)
CHAIN_ID = 57073
IS_MAINNET = True

# Confirmed directly from Nado's docs (Endpoints + Subscriptions pages).
# Using the unified endpoint pattern they recommend for new integrations.
GATEWAY_REST_URL = "https://api.prod.nado.xyz/gateway/v1"
GATEWAY_WS_URL = "wss://api.prod.nado.xyz/gateway/v1/ws"
SUBSCRIPTIONS_WS_URL = "wss://api.prod.nado.xyz/gateway/v1/subscribe"

# --- Markets to trade ---
# Starting with PUMP only, per request. product_id confirmed directly
# from Nado's own market list (PUMP-PERP = 30). To add more later,
# same pattern as Decibel: add the name here, add its Binance symbol
# below, add its notional ceilings, add its leverage - main.py will
# refuse to start if any of those are missing for a configured market.
MARKETS = {
    "PUMP/USD": 30,
}

# --- Whether order placement is allowed to use spot-margin borrowing.
# CONFIRMED from Nado's own rate-limit docs: this isn't about whether a
# trade actually uses leverage - it's a flag on every order controlling
# whether it's ALLOWED to borrow against spot balance if needed, and it
# directly controls which rate-limit bucket applies (same total wallet
# budget either way - 600 weight/minute - but "false" burns it 20x
# faster per order due to extra required health checks). Since we
# explicitly want leveraged exposure here (PUMP at 10x, confirmed by
# you), True is both the natural choice and the one with the full
# budget - not a tradeoff.
# NOTE: this value is NOT actually passed to individual orders anymore
# - nado_client.py confirmed via direct testing that explicitly setting
# spot_leverage (True OR False) on an order triggers a server-side
# "must be for a spot market" rejection on perp orders; omitting the
# field entirely is the only variant that works. Kept here only as
# documentation of which rate-limit tier we expect to fall under
# (omitting the field is documented to behave "as if true" per Nado's
# own docs) - not read anywhere in the order-placement code path.
SPOT_LEVERAGE = True

# Binance USD-M futures symbol (lowercase) used as the fair-value EMA
# whisper input - completely unchanged in role from the Decibel setup.
# Confirmed via find_pump_market.py before PUMP was ever added there.
BINANCE_SYMBOLS = {
    "PUMP/USD": "pumpusdt",
}

BINANCE_WHISPER_ENABLED = True
BINANCE_WHISPER_FAST_HALFLIFE_SEC = 1.0
BINANCE_WHISPER_SLOW_HALFLIFE_SEC = 5.0

# --- Per-market NOTIONAL ceiling (volume, not margin) and taker
# ceiling - unchanged in concept from Decibel. You said you'll manage
# margin/leverage sizing manually the same way as before, so these are
# starting points to adjust, not derived from anything Nado-specific.
MARKET_MAX_NOTIONAL_USD = {
    "PUMP/USD": 25.0,
}
MARKET_TAKER_MAX_NOTIONAL_USD = {
    "PUMP/USD": 25.0,
}

# Leverage - confirmed by you directly (10x on Nado for PUMP). Not
# independently cross-checked against Nado's own product config yet
# the way PUMP's Decibel leverage was cross-checked with
# find_pump_market.py - worth confirming via get_all_products's
# long_weight_initial_x18 field before relying on this for real
# margin math (1/leverage ≈ long_weight for a rough check).
MARKET_LEVERAGE = {
    "PUMP/USD": 10,
}
DEFAULT_LEVERAGE = 10
  
# Conservative floor retained for maker and emergency sizing. Normal
# taker entries use the separate smaller floor below.
MIN_NOTIONAL_USD = 100.0
TAKER_MIN_NOTIONAL_USD = 20.0

# --- Everything below this line is UNCHANGED from the Decibel config,
# copied exactly as requested - no strategy logic or tuning touched. ---

MIN_SPREAD_BPS = 10.0
MAX_SPREAD_BPS = 20.0
DIRECTIONAL_EDGE_FLOOR_BPS = 1.0
DIRECTIONAL_EDGE_SPREAD_MULT = 2.0
EMA_TERMS = [
    (1.0, 0.50, 0.50),
    (10.0, 0.33, 0.33),
    (60.0, 0.17, 0.17),
]
DIRECTIONAL_HYSTERESIS_RATIO = 0.75
DIRECTIONAL_STRONG_EDGE_SCORE = 2.0
DELTA_SKEW_SLOPE = 5.0
MIN_SIZE_FRAC = 0.7  # Maker-entry sizing fraction; dormant while maker entries are disabled.
CORRECTOR_POSITION_MAX_MARKOUT_BPS = 20.0
KILL_SWITCH_ACTION_FAILURE_WINDOW_SEC = 1.0
KILL_SWITCH_ACTION_FAILURE_THRESHOLD = 10
RATE_LIMIT_PAUSE_SEC = 1.0
SHUTDOWN_CLOSE_SLIPPAGE_BPS = 50.0
# SL submits first from the trigger quote, then widens only if still open.
STOP_LOSS_CLOSE_SLIPPAGE_BPS = 100.0
STOP_LOSS_CLOSE_MAX_SLIPPAGE_BPS = 500.0
SHUTDOWN_MAX_ATTEMPTS = 5
SHUTDOWN_RETRY_SEC = 0.25
# D: initial first-fill stop and one fixed, full-position maker target.
# At +100 bps, protect 20% of peak profit; never move the stop backward.
# No partial targets or signal-driven position exits.
STOP_LOSS_BPS = 30.0
TRAILING_ACTIVATION_BPS = 100.0
TRAILING_PROFIT_LOCK_RATIO = 0.20
TAKE_PROFIT_BPS = 200.0
STOP_LOSS_COOLDOWN_SEC = 180.0
# Master execution switch, read on process startup. False runs the same
# feeds/calculations/logging with ZERO order actions (including cleanup/SL/TP).
# Logging-only startup requires flat configured markets and no open orders.
TRADING_ENABLED = False
MAKER_ENTRY_ENABLED = False
TAKER_ENABLED = True
TAKER_REQUIRED_EDGE_BPS = 9.0
TAKER_FULL_SIZE_EDGE_BPS = 20.0
TAKER_EXTRA_SLIPPAGE_TICKS = 2
TAKER_COOLDOWN_SEC = 5.0
# Phoenix GREEN (wt1/tradition) on completed Binance 1m candles only.
# BUY below 20 / SELL above 80; permission expires at the next minute close.
PHOENIX_ENTRY_FILTER_ENABLED = True
PHOENIX_GREEN_BUY_BELOW = 20.0
PHOENIX_GREEN_SELL_ABOVE = 80.0
PHOENIX_MASTER = 9
PHOENIX_TIME1 = 6
PHOENIX_TIME2 = 3
POLL_INTERVAL_SEC = 1.0
POSITION_POLL_INTERVAL_SEC = 1.0
REQUOTE_PRICE_BUFFER_BPS = 3.0
REQUOTE_SIZE_BUFFER_PCT = 10.0
LOG_RETENTION_DAYS = 14
LOG_DEBUG_MIN_INTERVAL_SEC = 1.0
# Separate compact, cycle-sampled Nado BBO history. Closed chunks are gzip.
# At most one 4-MiB active file plus 14 compressed chunks (not 14 days).
BBO_LOG_MAX_BYTES = 4194304
BBO_LOG_BACKUP_COUNT = 14
BBO_LOG_HEARTBEAT_SEC = 1.0
