# Binance Futures API

Python client for Binance Futures API. Supports Testnet and Mainnet.

## Features

- Testnet & Mainnet support
- Automatic precision handling (LOT_SIZE, PRICE_FILTER)
- Rate limiting with auto backoff
- WebSocket price streaming
- Retry mechanism

## Installation

```bash
git clone https://github.com/yusufcmg/binance_futures_API.git
cd binance_futures_API
pip install -r requirements.txt
```

## Configuration

```bash
# For Testnet
cp config/testnet_config.example.json config/testnet_config.json

# For Mainnet
cp config/mainnet_config.example.json config/mainnet_config.json
```

Edit the config file and add your API credentials:

```json
{
    "api_credentials": {
        "api_key": "YOUR_API_KEY",
        "secret_key": "YOUR_SECRET_KEY"
    }
}
```

## Usage

```python
from binance_futures_api import BinanceFuturesAPI

api = BinanceFuturesAPI("config/testnet_config.json")

# Get balance
balance = api.get_usdt_balance()

# Get price
price = api.get_ticker_price("BTCUSDT")

# Place order (precision handled automatically)
order = api.place_market_order("BTCUSDT", "BUY", 0.001)

# Limit order
order = api.place_limit_order("BTCUSDT", "BUY", 0.001, 95000.00)

# Close position
api.close_position("BTCUSDT")
```

## Precision

Automatic precision is enabled by default:

```python
# Get precision info
precision = api.get_symbol_precision("BTCUSDT")

# Manual rounding (if needed)
qty = api.round_quantity("BTCUSDT", 0.123456789)
price = api.round_price("BTCUSDT", 98765.4321)
```

## API Methods

**Account**
- `get_account_info()` - Account info
- `get_usdt_balance()` - USDT balance
- `get_positions()` - All positions
- `get_position(symbol)` - Single position

**Trading**
- `place_market_order(symbol, side, quantity)`
- `place_limit_order(symbol, side, quantity, price)`
- `place_stop_market_order(symbol, side, quantity, stop_price)`
- `cancel_order(symbol, order_id)`
- `close_position(symbol)`
- `set_leverage(symbol, leverage)`

**Market Data**
- `get_ticker_price(symbol)`
- `get_klines(symbol, interval, limit)`
- `get_funding_rate(symbol)`

**Precision**
- `get_symbol_precision(symbol)`
- `round_quantity(symbol, quantity)`
- `round_price(symbol, price)`
- `validate_order(symbol, quantity, price)`

## Error Handling

```python
from binance_futures_api import (
    BinanceAPIError,
    InvalidOrderError,
    InsufficientBalanceError
)

try:
    api.place_market_order("BTCUSDT", "BUY", 0.001)
except InvalidOrderError as e:
    print(f"Invalid order: {e}")
except InsufficientBalanceError as e:
    print(f"Not enough balance: {e}")
```

## Project Structure

```
binance-futures-api/
├── binance_futures_api.py
├── requirements.txt
├── config/
│   ├── testnet_config.example.json
│   └── mainnet_config.example.json
└── examples/
    ├── basic_usage.py
    ├── precision_demo.py
    └── trading_example.py
```

## License

MIT

## Disclaimer

Use at your own risk. Test on Testnet first.

## Links

- [Binance Futures API Docs](https://binance-docs.github.io/apidocs/futures/en/)
- [Testnet](https://testnet.binancefuture.com/)
