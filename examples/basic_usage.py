from binance_futures_api import BinanceFuturesAPI
from datetime import datetime


def main():
    # Initialize API (use testnet_config.json for testing, mainnet_config.json for real trading)
    api = BinanceFuturesAPI("config/testnet_config.json")
    
    print("=" * 60)
    print("Binance Futures API - Basic Usage Demo")
    print("=" * 60)
    
    # Server Status
    print("\nServer Status")
    print("-" * 40)
    server_time = api.get_server_time()
    print(f"Server Time: {datetime.fromtimestamp(server_time/1000)}")
    
    # Account Info
    print("\nAccount Information")
    print("-" * 40)
    account = api.get_account_info()
    print(f"Can Trade: {account.get('canTrade', False)}")
    
    usdt_balance = api.get_usdt_balance()
    print(f"USDT Balance: {usdt_balance:.2f}")
    
    # Market Data
    print("\nMarket Data")
    print("-" * 40)
    for symbol in ["BTCUSDT", "ETHUSDT"]:
        price = api.get_ticker_price(symbol)
        if price:
            print(f"{symbol}: ${price:,.2f}")
        
        funding = api.get_funding_rate(symbol)
        print(f"  Funding Rate: {funding['funding_rate'] * 100:.4f}%")
    
    # Open Positions
    print("\nOpen Positions")
    print("-" * 40)
    positions = api.get_positions()
    open_positions = [p for p in positions if float(p.get('positionAmt', 0)) != 0]
    
    if open_positions:
        for pos in open_positions:
            amt = float(pos['positionAmt'])
            pnl = float(pos.get('unRealizedProfit', 0))
            side = "LONG" if amt > 0 else "SHORT"
            print(f"  {pos['symbol']}: {side} {abs(amt)} | PnL: {pnl:.2f} USDT")
    else:
        print("  No open positions")
    
    # Precision Info
    print("\nSymbol Precision")
    print("-" * 40)
    for symbol in ["BTCUSDT", "ETHUSDT"]:
        precision = api.get_symbol_precision(symbol)
        print(f"{symbol}: step={precision['step_size']}, tick={precision['tick_size']}, min_notional={precision['min_notional']} USDT")
    
    print("\n" + "=" * 60)
    print("Demo completed!")


if __name__ == "__main__":
    main()
