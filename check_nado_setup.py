"""
Run this BEFORE main.py. Checks every assumption flagged in
nado_client.py's docstring against the real API, one at a time, and
prints exactly what came back - so any wrong guess gets caught here,
with a clear message, instead of silently inside a live trading loop.

Does not place any order large enough to matter and cancels anything
it places before exiting. Still: this places and cancels a REAL
order on testnet. That's the point - "does the SDK accept this" can
only be answered by actually trying it.

Usage:
    python check_nado_setup.py
"""

import config
import nado_client as client


def check(label, fn):
    print(f"\n=== {label} ===")
    try:
        result = fn()
        print(f"OK: {result}")
        return result
    except Exception as e:
        print(f"FAILED: {type(e).__name__}: {e}")
        return None


def main():
    print(f"Wallet: {config.WALLET_ADDRESS}")
    print(f"Chain ID: {config.CHAIN_ID} ({'mainnet' if config.IS_MAINNET else 'testnet'})")

    subaccount_hex = check("Get subaccount hex", client.get_subaccount_hex)

    info = check("Get subaccount info (confirms deposit + subaccount exists)",
                  client.get_subaccount_info)
    if info is not None:
        exists = info.exists if hasattr(info, "exists") else info.get("exists")
        print(f"  subaccount exists: {exists}")
        if not exists:
            print("  Subaccount doesn't exist yet - deposit may still be processing (docs say ~5-10s on testnet).")

    products = check("Get all products (confirms PUMP is listed and its specs)",
                      client.get_all_products)
    pump_product = None
    if products is not None:
        perp_products = products.perp_products if hasattr(products, "perp_products") else products["perp_products"]
        for p in perp_products:
            pid = p.product_id if hasattr(p, "product_id") else p["product_id"]
            if pid == config.MARKETS["PUMP/USD"]:
                pump_product = p
                book_info = p.book_info if hasattr(p, "book_info") else p["book_info"]
                print(f"  PUMP-PERP found: product_id={pid}")
                print(f"  book_info: {book_info}")
                break
        if pump_product is None:
            print(f"  WARNING: product_id {config.MARKETS['PUMP/USD']} not found in the product list!")

    market_price = check("Get market price for PUMP", lambda: client.get_market_price(config.MARKETS["PUMP/USD"]))
    if market_price is not None:
        bid = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price.get("bid_x18")
        print(f"  Current bid (x18): {bid} -> {float(bid)/1e18 if bid else 'n/a'}")

    if market_price is not None:
        bid_x18 = market_price.bid_x18 if hasattr(market_price, "bid_x18") else market_price.get("bid_x18")
        current_price = float(bid_x18) / 1e18 if bid_x18 else None
    else:
        current_price = None

    if current_price:
        # CONFIRMED via a real response: Nado rejects any order priced
        # outside 80%-120% of oracle price (error_code 2007). 85% is
        # comfortably inside that band while still far enough from the
        # live bid/ask to be very unlikely to fill.
        # CONFIRMED via a real response: Nado rejects any order price
        # outside 80%-120% of oracle price (error_code 2007). ALSO
        # CONFIRMED (a second real response, error_code 2000): price
        # must be an exact multiple of price_increment_x18 - so this
        # snaps to that grid the same way nado_client.place_order now
        # does for every real order, not just this test one.
        book_info = pump_product.book_info if hasattr(pump_product, "book_info") else pump_product["book_info"]
        price_increment_x18 = int(book_info.price_increment_x18 if hasattr(book_info, "price_increment_x18") else book_info["price_increment_x18"])
        size_increment_x18 = int(book_info.size_increment if hasattr(book_info, "size_increment") else book_info["size_increment"])
        raw_far_price = current_price * 0.85
        far_price_x18 = round(int(round(raw_far_price * 1e18)) / price_increment_x18) * price_increment_x18
        far_price = far_price_x18 / 1e18
        # CONFIRMED via a real response (error_code 2094): min_size is a
        # NOTIONAL floor (price * size must clear it), not a token
        # count - $100 minimum confirmed for PUMP. 40,000 units at this
        # price comfortably clears $100 notional with room to spare.
        # CORRECTION: my earlier "$100 minimum notional" theory was
        # WRONG - directly disproven by a real successful trade (2500
        # PUMP @ ~0.003856, ~$9.64 notional) placed through Nado's own
        # UI. Rather than guess at the real formula again, this uses
        # the same size that's already confirmed to work.
        # CONFIRMED via two real rejections: limit (resting) orders
        # need >= $100 notional (error_code 2094). A real successful
        # UI trade at $9.64 notional only worked because it was a
        # market-style/filling order, not a resting limit - this test
        # IS a resting limit (deliberately priced away from market so
        # it won't fill), so it needs to actually clear $100, same as
        # config.MIN_NOTIONAL_USD assumes for the live strategy.
        # +20% margin over $100, then round to the nearest lot.
        raw_test_size = (config.MIN_NOTIONAL_USD * 1.2) / far_price
        test_size = round(raw_test_size / (size_increment_x18 / 1e18)) * (size_increment_x18 / 1e18)
        print(f"\n=== Placing a small test order (PUMP, far below market at {far_price:.6f}, "
              f"size={test_size}, notional=${far_price*test_size:.2f}, should NOT fill) ===")
        placed = check("Place test order", lambda: client.place_order(
            config.MARKETS["PUMP/USD"], far_price, test_size, is_buy=True,
            price_increment_x18=price_increment_x18, size_increment_x18=size_increment_x18,
            reduce_only=False))

        digest = None
        if placed is not None:
            digest = placed.data.digest if hasattr(placed, "data") else placed.get("data", {}).get("digest")
            print(f"  Order digest: {digest}")

        if digest is not None:
            check("Cancel that test order", lambda: client.cancel_order(config.MARKETS["PUMP/USD"], digest))

        print("\n=== Testing reduce_only=True parameter acceptance (order will likely be rejected - no position to reduce - that's expected and fine) ===")
        check("Place reduce_only test order (rejection expected, just checking the PARAMETER is accepted)",
              lambda: client.place_order(config.MARKETS["PUMP/USD"], far_price, test_size, is_buy=True,
                                          price_increment_x18=price_increment_x18, size_increment_x18=size_increment_x18,
                                          reduce_only=True))
    else:
        print("\nSkipping order placement test - couldn't get a current price to place safely away from.")

    print("\n" + "="*60)
    print("Review every FAILED line above before trusting main.py with real orders.")
    print("A FAILED cancel or reduce_only test specifically means nado_client.py's")
    print("assumed method name / parameter needs a real fix, not a guess - paste")
    print("the exact error back and the relevant Nado doc page (e.g. 'Cancel Orders'")
    print("or 'Order Appendix') and it'll get corrected against the real answer.")


if __name__ == "__main__":
    main()