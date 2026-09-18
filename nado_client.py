"""
Nado execution layer - replaces decibel_client.py entirely. Uses the
official `nado_protocol` Python SDK for signing (EIP-712) and
submission.

Every function in this file is now built against CONFIRMED ground
truth - actual field names and method sources pulled directly from the
installed SDK (not inferred from partial doc examples), after two real
bugs were found and fixed this way:
  1. Explicitly passing spot_leverage (True OR False) on an order
     triggers a false "must be for a spot market" rejection on perp
     orders - confirmed by testing all three variants directly.
     Omitting the field entirely is the only one that works. Every
     place_order call below omits it accordingly.
  2. At x18 scale (~1e22-1e23 for ordinary order sizes), a 64-bit float
     cannot represent the exact integer - int(round(value * 1e18))
     silently produces a value off by millions of units, which then
     fails the exchange's exact-divisibility check. _snap_to_increment
     uses Decimal + pure integer arithmetic throughout to avoid this.

cancel_and_place is Nado's real, documented atomic replace endpoint
(confirmed via CancelAndPlaceParams' actual signature) - main.py now
uses this instead of a manual cancel-then-place, matching the
atomicity Decibel's own bulk replace had, just per-side rather than
both-sides-at-once (no evidence a two-sided atomic replace exists on
Nado - each side is still applied independently, same as before, just
each one is now atomic in itself rather than a manual two-step).
"""

from decimal import Decimal

import requests

from nado_protocol.client import create_nado_client, NadoClientMode
from nado_protocol.engine_client.types.execute import (
    PlaceOrderParams, OrderParams, CancelOrdersParams, CancelAndPlaceParams,
    CancelAndPlaceRequest, CancelProductOrdersParams,
)
from nado_protocol.contracts.types import NadoExecuteType
from nado_protocol.utils.order import build_appendix
from nado_protocol.utils.expiration import OrderType, get_expiration_timestamp
from nado_protocol.utils.bytes32 import subaccount_to_hex
from nado_protocol.utils.nonce import gen_order_nonce

import config

X18 = 10 ** 18
_client = None


def _require_trading_enabled():
    """Final execution barrier, before SDK initialization/signing/submission."""
    if config.TRADING_ENABLED is not True:
        raise RuntimeError("TRADING_ENABLED is off: all order actions are disabled")


def get_client():
    global _client
    if _client is None:
        if not config.PRIVATE_KEY_HEX:
            raise RuntimeError(
                "NADO_PRIVATE_KEY_HEX environment variable is required"
            )
        mode = NadoClientMode.MAINNET if config.IS_MAINNET else NadoClientMode.TESTNET
        _client = create_nado_client(mode, config.PRIVATE_KEY_HEX)
    return _client


def get_subaccount_hex() -> str:
    client = get_client()
    return subaccount_to_hex(client.context.signer.address, config.SUBACCOUNT_NAME)


def get_all_products() -> dict:
    """ONE call covers every product Nado lists - matches the same
    "fetch once, not once per market" fix already applied on the
    Decibel side."""
    client = get_client()
    return client.context.engine_client.get_all_products()


def get_subaccount_info() -> dict:
    """Returns balances, positions, and health for our subaccount in
    one call - Nado's own response already bundles both, unlike
    Decibel where this took two separate calls."""
    client = get_client()
    return client.context.engine_client.get_subaccount_info(get_subaccount_hex())


def get_market_price(product_id: int):
    """Engine's own bid/ask - diagnostics only, NOT used for the live
    trading decision (that comes from the book_depth/best_bid_offer
    WebSocket stream)."""
    client = get_client()
    return client.context.engine_client.get_market_price(product_id)


def get_open_orders(product_id: int):
    """Returns the exchange's authoritative open orders for one product."""
    client = get_client()
    data = client.market.get_subaccount_open_orders(product_id, get_subaccount_hex())
    return data.orders if hasattr(data, "orders") else data["orders"]


def get_position_size(product_id: int) -> float:
    """Returns the authoritative signed perp position size for one product."""
    info = get_subaccount_info()
    perp_balances = info.perp_balances if hasattr(info, "perp_balances") else info["perp_balances"]
    match = next((b for b in perp_balances
                  if (b.product_id if hasattr(b, "product_id") else b["product_id"]) == product_id), None)
    if match is None:
        return 0.0
    amount = match.balance.amount if hasattr(match, "balance") else match["balance"]["amount"]
    return float(amount) / X18


def _entry_first_fill_price(data, product_id, digest, side, subaccount):
    """Extract the actual first execution, not an IOC limit or order VWAP.

    Refuse an incomplete history page unless it contains the provable first
    match (cumulative base == this match's base), starting from flat.
    Archive quote_filled includes charged fees; add them back for price.
    """
    for match in data["matches"]:
        if match.get("digest") != digest:
            continue
        order = match["order"]
        pre = match["pre_balance"]["base"]["perp"]
        base = Decimal(match["base_filled"])
        if (order["sender"].lower() != subaccount.lower()
                or int(pre["product_id"]) != product_id
                or int(pre["balance"]["amount"]) != 0
                or base == 0 or (1 if base > 0 else -1) != side
                or Decimal(match["cumulative_base_filled"]) != base):
            continue
        quote = (Decimal(match["quote_filled"]) + Decimal(match["fee"])
                 + Decimal(match.get("builder_fee", "0")))
        price = -quote / base
        if price.is_finite() and price > 0:
            return float(price)
    return None


def get_entry_first_fill_price(product_id: int, digest: str, side: int):
    """One read-only, bounded lookup for a delayed/missing entry fill.

    Matches has no digest request filter, so request this subaccount/product
    only and select the exact digest locally. No pagination or HTTP retries.
    Keep the raw response: the installed SDK discards pre_balance metadata.
    """
    subaccount = get_subaccount_hex()
    endpoint = get_client().context.indexer_client.url
    response = requests.post(
        endpoint,
        json={"matches": {"subaccounts": [subaccount], "product_ids": [product_id],
                          "isolated": False, "limit": 100}},
        headers={"Accept-Encoding": "gzip"}, timeout=(1.0, 2.0),
    )
    response.raise_for_status()
    return _entry_first_fill_price(response.json(), product_id, digest, side, subaccount)


def _snap_to_increment(value: float, increment_x18) -> int:
    """Returns a valid x18 integer for a price or size, snapped to the
    nearest multiple of the market's increment. See module docstring
    for why this uses Decimal + integer-only arithmetic throughout,
    with zero floating-point steps anywhere in the chain - confirmed
    necessary by a real rejection, not a theoretical concern."""
    increment = int(increment_x18)
    raw_x18 = int(Decimal(str(value)) * Decimal(X18))
    return ((raw_x18 + increment // 2) // increment) * increment


def _build_order(product_id: int, price: float, size: float, is_buy: bool,
                  price_increment_x18, size_increment_x18,
                  order_type=OrderType.DEFAULT, reduce_only: bool = False,
                  expiration_sec: float = 600.0) -> OrderParams:
    """Shared order-construction logic used by every place path below -
    single order, IOC, and the place-half of cancel_and_place. Keeping
    this in one place means the snapping/appendix logic can't drift
    between the different call sites."""
    signed_amount = size if is_buy else -size
    amount = (_snap_to_increment(signed_amount, size_increment_x18) if signed_amount >= 0
              else -_snap_to_increment(-signed_amount, size_increment_x18))
    appendix = (build_appendix(order_type, reduce_only=reduce_only) if reduce_only
                else build_appendix(order_type))
    return OrderParams(
        sender=get_subaccount_hex(),
        priceX18=_snap_to_increment(price, price_increment_x18),
        amount=amount,
        expiration=get_expiration_timestamp(expiration_sec),
        nonce=gen_order_nonce(),
        appendix=appendix,
    )


def place_order(product_id: int, price: float, size: float, is_buy: bool,
                 price_increment_x18, size_increment_x18,
                 reduce_only: bool = False, expiration_sec: float = 600.0) -> dict:
    """Places a single limit order - used for the FIRST placement on a
    side (nothing currently resting to replace). Once something is
    resting, apply_side in main.py switches to cancel_and_place
    instead. spot_leverage is deliberately omitted - see module
    docstring, point 1."""
    _require_trading_enabled()
    client = get_client()
    order = _build_order(product_id, price, size, is_buy, price_increment_x18,
                          size_increment_x18, OrderType.POST_ONLY, reduce_only, expiration_sec)
    params = PlaceOrderParams(product_id=product_id, order=order)
    return client.market.place_order(params)


def place_ioc_order(product_id: int, price: float, size: float, is_buy: bool,
                     price_increment_x18, size_increment_x18,
                     reduce_only: bool = False) -> dict:
    """Places an Immediate-or-Cancel order - the Nado equivalent of
    taker.py's IOC fires."""
    _require_trading_enabled()
    client = get_client()
    order = _build_order(product_id, price, size, is_buy, price_increment_x18,
                          size_increment_x18, OrderType.IOC, reduce_only, 10.0)
    params = PlaceOrderParams(product_id=product_id, order=order)
    return client.market.place_order(params)


def cancel_and_place(product_id: int, cancel_digest: str, price: float, size: float, is_buy: bool,
                      price_increment_x18, size_increment_x18,
                      reduce_only: bool = False, expiration_sec: float = 600.0) -> dict:
    """Atomically cancels one resting order and places its replacement
    in a single request - Nado's real, documented "Cancel And Place"
    endpoint (CancelAndPlaceParams confirmed directly from the
    installed SDK). This is what apply_side uses once a side already
    has a resting order to replace.

    The replacement uses Nado's place_requires_unfilled guard: if the
    old order partially or fully filled before this request lands, the
    new quote is aborted rather than creating duplicate exposure.

    nado-protocol 2.0.0's request model predates this API field, so the
    SDK still prepares and signs both transactions and we add the
    documented field to its serialized request before submission."""
    _require_trading_enabled()
    client = get_client()
    order = _build_order(product_id, price, size, is_buy, price_increment_x18,
                          size_increment_x18, OrderType.POST_ONLY, reduce_only, expiration_sec)
    place_params = PlaceOrderParams(product_id=product_id, order=order)
    cancel_params = CancelOrdersParams(
        sender=get_subaccount_hex(),
        productIds=[product_id],
        digests=[cancel_digest],
    )
    engine = client.context.engine_client
    cancel_params = engine.prepare_execute_params(
        CancelOrdersParams.model_validate(cancel_params), True
    )
    cancel_params.signature = cancel_params.signature or engine._sign(
        NadoExecuteType.CANCEL_ORDERS, cancel_params.dict()
    )
    place_params = PlaceOrderParams.model_validate(place_params)
    place_params.order = engine.prepare_execute_params(place_params.order, True)
    place_params.signature = place_params.signature or engine._sign(
        NadoExecuteType.PLACE_ORDER,
        place_params.order.dict(),
        place_params.product_id,
    )
    request = CancelAndPlaceRequest(
        cancel_and_place=CancelAndPlaceParams(
            cancel_orders=cancel_params,
            place_order=place_params,
        )
    )
    request.cancel_and_place["place_requires_unfilled"] = True
    return engine._execute(request)


def cancel_order(product_id: int, digest: str) -> dict:
    """Cancels a single resting order by digest - used when a decision
    says "no order should be resting here anymore" (not being
    replaced, just removed)."""
    _require_trading_enabled()
    client = get_client()
    params = CancelOrdersParams(
        sender=get_subaccount_hex(),
        productIds=[product_id],
        digests=[digest],
    )
    return client.market.cancel_orders(params)


def cancel_all_orders(product_id: int) -> dict:
    """Cancels every resting order for a product, regardless of digest
    - used on shutdown as a safety net in case our own local tracking
    of what's resting ever drifted from reality. Uses the dedicated
    cancel_product_orders endpoint (CancelOrdersParams' own digests
    field is required/non-empty, so it can't express "cancel
    everything" - this is the correct endpoint for that, confirmed via
    the SDK's actual class fields)."""
    _require_trading_enabled()
    client = get_client()
    params = CancelProductOrdersParams(
        sender=get_subaccount_hex(),
        productIds=[product_id],
    )
    return client.market.cancel_product_orders(params)
