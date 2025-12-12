# WARNING: This script can place REAL orders on Mainnet!

from binance_futures_api import (
    BinanceFuturesAPI,
    BinanceAPIError,
    InvalidOrderError,
    InsufficientBalanceError
)


def main():
    api = BinanceFuturesAPI("config/testnet_config.json")
    symbol = "BTCUSDT"
    
    print("=" * 60)
    print("Binance Futures API - Trading Demo")
    print("=" * 60)
    
    # Pre-trade checks
    balance = api.get_usdt_balance()
    price = api.get_ticker_price(symbol)
    precision = api.get_symbol_precision(symbol)
    
    print(f"\nUSDT Balance: ${balance:.2f}")
    print(f"Current Price: ${price:,.2f}")
    print(f"Min Quantity: {precision['min_qty']}")
    
    position = api.get_position(symbol)
    if position:
        amt = float(position['positionAmt'])
        print(f"Current Position: {amt}")
    else:
        print("Current Position: None")
    
    # Set leverage
    try:
        result = api.set_leverage(symbol, 5)
        print(f"Leverage: {result.get('leverage')}x")
    except BinanceAPIError as e:
        print(f"Leverage: {e}")
    
    # Calculate order quantity
    order_qty = api.round_quantity(symbol, max(precision['min_qty'], 0.001))
    required_margin = (order_qty * price) / 5
    
    print(f"\nOrder quantity: {order_qty}")
    print(f"Required margin: ${required_margin:.2f}")
    
    if balance < required_margin * 1.1:
        print("Insufficient balance")
        return
    
    # Example: Place market order (uncomment to execute)
    # order = api.place_market_order(symbol, "BUY", order_qty)
    # print(f"Order placed: {order.get('orderId')}")
    
    # Example: Place limit order (uncomment to execute)
    # limit_price = api.round_price(symbol, price * 0.99)
    # order = api.place_limit_order(symbol, "BUY", order_qty, limit_price)
    
    # Example: Close position (uncomment to execute)
    # api.close_position(symbol)
    
    print("\n" + "=" * 60)
    print("Demo completed! Uncomment order lines to execute trades.")


if __name__ == "__main__":
    main()
