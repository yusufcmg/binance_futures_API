from binance_futures_api import BinanceFuturesAPI


def main():
    api = BinanceFuturesAPI("config/testnet_config.json")
    
    print("=" * 70)
    print("Precision Handling Demo")
    print("=" * 70)
    
    for symbol in ["BTCUSDT", "ETHUSDT"]:
        print(f"\n{symbol}")
        print("-" * 40)
        
        precision = api.get_symbol_precision(symbol)
        print(f"Step Size: {precision['step_size']}")
        print(f"Tick Size: {precision['tick_size']}")
        print(f"Min Notional: {precision['min_notional']} USDT")
        
        # Quantity rounding examples
        print("\nQuantity Rounding:")
        for qty in [0.123456789, 0.001, 1.9999]:
            rounded = api.round_quantity(symbol, qty)
            is_valid, _ = api.validate_quantity(symbol, rounded)
            status = "✅" if is_valid else "❌"
            print(f"  {qty} → {rounded} {status}")
        
        # Price rounding examples
        current_price = api.get_ticker_price(symbol) or 100
        print("\nPrice Rounding:")
        for factor in [1.00123, 0.99876]:
            price = current_price * factor
            rounded = api.round_price(symbol, price)
            print(f"  {price:.6f} → {rounded}")
    
    print("\n" + "=" * 70)
    print("Auto-precision is enabled by default in place_order()")
    print("=" * 70)


if __name__ == "__main__":
    main()
