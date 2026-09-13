"""
Run on the EC2 server, same venv. Tests whether explicitly passing
spot_leverage=True (what our code currently does) behaves differently
from leaving it unset (None, the field's own pydantic default) - a
much simpler thing to isolate than digging further into SDK internals.
Uses the same $120-notional test order pattern as check_nado_setup.py.
"""
import os

from nado_protocol.client import create_nado_client, NadoClientMode
from nado_protocol.engine_client.types.execute import PlaceOrderParams, OrderParams
from nado_protocol.utils.order import build_appendix
from nado_protocol.utils.expiration import OrderType, get_expiration_timestamp
from nado_protocol.utils.bytes32 import subaccount_to_hex
from nado_protocol.utils.nonce import gen_order_nonce

PRIVATE_KEY = os.environ.get("NADO_PRIVATE_KEY_HEX")
if not PRIVATE_KEY:
    raise RuntimeError("NADO_PRIVATE_KEY_HEX environment variable is required")
PUMP_PRODUCT_ID = 30

client = create_nado_client(NadoClientMode.TESTNET, PRIVATE_KEY)
sender = subaccount_to_hex(client.context.signer.address, "default")

market_price = client.context.engine_client.get_market_price(PUMP_PRODUCT_ID)
bid_x18 = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price["bid_x18"]
current_price = float(bid_x18) / 1e18
price_increment_x18 = 1000000000000  # confirmed for PUMP
size_increment_x18 = 100000000000000000000  # confirmed for PUMP

raw_far_price_x18 = int(round(current_price * 0.85 * 1e18))
far_price_x18 = round(raw_far_price_x18 / price_increment_x18) * price_increment_x18
far_price = far_price_x18 / 1e18
test_size = round((120.0 / far_price) / (size_increment_x18 / 1e18)) * (size_increment_x18 / 1e18)
from decimal import Decimal
amount_x18 = int(Decimal(str(test_size)) * Decimal(10**18))

print(f"Testing with price={far_price}, size={test_size}, notional=${far_price*test_size:.2f}\n")


def try_place(label, spot_leverage_value):
    print(f"=== {label} (spot_leverage={spot_leverage_value!r}) ===")
    order = OrderParams(
        sender=sender,
        priceX18=far_price_x18,
        amount=amount_x18,
        expiration=get_expiration_timestamp(60.0),
        nonce=gen_order_nonce(),
        appendix=build_appendix(OrderType.DEFAULT),
    )
    kwargs = dict(product_id=PUMP_PRODUCT_ID, order=order)
    if spot_leverage_value is not None:
        kwargs["spot_leverage"] = spot_leverage_value
    params = PlaceOrderParams(**kwargs)
    try:
        result = client.market.place_order(params)
        print(f"OK: {result}")
        return result
    except Exception as e:
        print(f"FAILED: {e}")
        return None


try_place("Explicit True (current behavior)", True)
try_place("Explicit False", False)
try_place("Omitted entirely (field default None)", None)
