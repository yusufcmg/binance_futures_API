import json
import hmac
import hashlib
import time
import threading
from typing import Dict, List, Optional, Any, Union
from datetime import datetime, timezone
import logging
from functools import wraps
from decimal import Decimal, ROUND_DOWN
import math

try:
    import requests
    from requests.adapters import HTTPAdapter
    from requests.packages.urllib3.util.retry import Retry
    import websocket
except ImportError as e:
    print(f"Required packages not installed: {e}")
    print("Please run: pip install requests websocket-client")
    raise


# Custom Exceptions
class BinanceAPIError(Exception):
    """Base exception for Binance API errors"""
    pass

class RateLimitError(BinanceAPIError):
    """Rate limit exceeded"""
    pass

class NetworkError(BinanceAPIError):
    """Network connectivity error"""
    pass

class InsufficientBalanceError(BinanceAPIError):
    """Insufficient balance for trade"""
    pass

class InvalidOrderError(BinanceAPIError):
    """Invalid order parameters"""
    pass

class BinanceFuturesAPI:
    """
    Binance Futures API client with retry, rate limiting, and precision handling.
    
    Supports both Testnet and Mainnet environments.
    
    Features:
        - Automatic quantity/price precision adjustment (LOT_SIZE, PRICE_FILTER)
        - Rate limiting with automatic backoff
        - Connection pooling and retry strategy
        - WebSocket price streaming
        - Comprehensive error handling
    
    Example:
        >>> api = BinanceFuturesAPI("config/testnet_config.json")
        >>> api.place_market_order("BTCUSDT", "BUY", quantity=0.001)
    """
    
    # Rate limiting
    MAX_REQUESTS_PER_MINUTE = 1200  # Binance limit
    REQUEST_WEIGHT_LIMIT = 2400     # Per minute
    
    # Mainnet URLs
    MAINNET_API_URL = "https://fapi.binance.com/fapi"
    MAINNET_WS_URL = "wss://fstream.binance.com"
    
    # Testnet URLs
    TESTNET_API_URL = "https://testnet.binancefuture.com/fapi"
    TESTNET_WS_URL = "wss://stream.binancefuture.com"
    
    def __init__(self, config_path: str = "config/config.json"):
        with open(config_path, 'r') as f:
            self.config = json.load(f)
        
        self.api_key = self.config["api_credentials"]["api_key"]
        self.secret_key = self.config["api_credentials"]["secret_key"]
        self.base_url = self.config["testnet_config"]["api_url"]
        self.ws_url = self.config["testnet_config"]["ws_url"]
        
        # Session with connection pooling and retry strategy
        self.session = requests.Session()
        retry_strategy = Retry(
            total=3,
            backoff_factor=1,  # 1, 2, 4 seconds
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "POST", "DELETE"]
        )
        adapter = HTTPAdapter(
            max_retries=retry_strategy,
            pool_connections=10,
            pool_maxsize=20
        )
        self.session.mount("http://", adapter)
        self.session.mount("https://", adapter)
        self.session.headers.update({"X-MBX-APIKEY": self.api_key})
        
        # Rate limiting tracking
        self.request_timestamps = []
        self.request_weights = []
        
        # WebSocket connections
        self.ws_connections = {}
        self.price_data = {}
        
        # Exchange info cache (for precision calculations)
        self._exchange_info_cache: Optional[Dict] = None
        self._exchange_info_timestamp: float = 0
        self._exchange_info_ttl: int = 3600  # 1 hour cache TTL
        
        log_config = self.config.get("logging", {})
        log_level = getattr(logging, log_config.get("level", "INFO"))
        
        handlers = [logging.StreamHandler()]
        if log_config.get("file_output", False):
            log_dir = log_config.get("log_dir", "logs")
            from pathlib import Path
            Path(log_dir).mkdir(parents=True, exist_ok=True)
            log_file = Path(log_dir) / "binance_api.log"
            handlers.append(logging.FileHandler(log_file))
        
        logging.basicConfig(
            level=log_level,
            format='%(asctime)s | %(levelname)s | %(message)s',
            handlers=handlers
        )
        self.logger = logging.getLogger(__name__)
        
    def _generate_signature(self, params: Dict) -> str:
        query_string = "&".join([f"{k}={v}" for k, v in params.items()])
        return hmac.new(
            self.secret_key.encode('utf-8'),
            query_string.encode('utf-8'),
            hashlib.sha256
        ).hexdigest()
    
    def _check_rate_limit(self, weight: int = 1):
        now = time.time()
        
        filtered_data = [(ts, w) for ts, w in zip(self.request_timestamps, self.request_weights) if now - ts < 60]
        if filtered_data:
            self.request_timestamps, self.request_weights = zip(*filtered_data)
            self.request_timestamps = list(self.request_timestamps)
            self.request_weights = list(self.request_weights)
        else:
            self.request_timestamps = []
            self.request_weights = []
        
        if len(self.request_timestamps) >= self.MAX_REQUESTS_PER_MINUTE:
            sleep_time = 60 - (now - self.request_timestamps[0])
            if sleep_time > 0:
                self.logger.warning(f"⚠️ Rate limit approaching, waiting {sleep_time:.1f}s...")
                time.sleep(sleep_time)
        
        if sum(self.request_weights) + weight >= self.REQUEST_WEIGHT_LIMIT:
            sleep_time = 60 - (now - self.request_timestamps[0])
            if sleep_time > 0:
                self.logger.warning(f"⚠️ Weight limit approaching, waiting {sleep_time:.1f}s...")
                time.sleep(sleep_time)
        
        self.request_timestamps.append(now)
        self.request_weights.append(weight)
    
    def _request(self, method: str, endpoint: str, params: Optional[Dict] = None, 
                 signed: bool = False, weight: int = 1, retry_count: int = 3) -> Union[Dict, List]:
        if params is None:
            params = {}
        
        self._check_rate_limit(weight)
        
        if signed:
            params['timestamp'] = int(time.time() * 1000)
            params['signature'] = self._generate_signature(params)
        
        url = f"{self.base_url}{endpoint}"
        last_exception = None
        
        for attempt in range(retry_count):
            try:
                if method == "GET":
                    response = self.session.get(url, params=params, timeout=10)
                elif method == "POST":
                    response = self.session.post(url, params=params, timeout=10)
                elif method == "DELETE":
                    response = self.session.delete(url, params=params, timeout=10)
                else:
                    raise ValueError(f"Unsupported method: {method}")
                
                response.raise_for_status()
                return response.json()
                
            except requests.exceptions.HTTPError as e:
                if e.response.status_code == 429:
                    retry_after = int(e.response.headers.get('Retry-After', 60))
                    self.logger.error(f"Rate limit exceeded! Waiting {retry_after}s...")
                    time.sleep(retry_after)
                    last_exception = RateLimitError(f"Rate limit exceeded: {e}")
                elif e.response.status_code == 418:
                    self.logger.critical(f"IP BANNED!")
                    raise RateLimitError("IP banned by Binance")
                elif e.response.status_code in [400, 401, 403]:
                    error_data = e.response.json() if e.response.text else {}
                    error_msg = error_data.get('msg', str(e))
                    self.logger.error(f"API Error [{e.response.status_code}]: {error_msg}")
                    if 'insufficient balance' in error_msg.lower():
                        raise InsufficientBalanceError(error_msg)
                    elif any(word in error_msg.lower() for word in ['order', 'quantity', 'price']):
                        raise InvalidOrderError(error_msg)
                    else:
                        raise BinanceAPIError(error_msg)
                elif e.response.status_code >= 500:
                    self.logger.warning(f"Server error [{e.response.status_code}], retry {attempt + 1}/{retry_count}")
                    time.sleep(2 ** attempt)
                    last_exception = e
                else:
                    raise BinanceAPIError(f"HTTP {e.response.status_code}: {e}")
            except requests.exceptions.ConnectionError as e:
                self.logger.warning(f"Connection error, retry {attempt + 1}/{retry_count}")
                time.sleep(2 ** attempt)
                last_exception = NetworkError(f"Connection error: {e}")
            except requests.exceptions.Timeout as e:
                self.logger.warning(f"Timeout, retry {attempt + 1}/{retry_count}")
                time.sleep(2 ** attempt)
                last_exception = NetworkError(f"Timeout: {e}")
            except requests.exceptions.RequestException as e:
                self.logger.error(f"Request failed: {e}")
                last_exception = BinanceAPIError(str(e))
                break
        
        if last_exception:
            raise last_exception
        raise BinanceAPIError("Request failed after all retries")
    
    # ==================== Exchange Info & Precision Methods ====================
    
    def get_exchange_info(self, force_refresh: bool = False) -> Dict:
        now = time.time()
        
        if (not force_refresh and 
            self._exchange_info_cache is not None and 
            now - self._exchange_info_timestamp < self._exchange_info_ttl):
            return self._exchange_info_cache
        
        response = self._request("GET", "/v1/exchangeInfo")
        if isinstance(response, dict):
            self._exchange_info_cache = response
            self._exchange_info_timestamp = now
            self.logger.debug("Exchange info cached")
            return response
        raise ValueError("Invalid exchange info response")
    
    def get_symbol_info(self, symbol: str) -> Dict:
        exchange_info = self.get_exchange_info()
        for s in exchange_info.get("symbols", []):
            if s["symbol"] == symbol:
                return s
        raise ValueError(f"Symbol {symbol} not found")
    
    def get_symbol_precision(self, symbol: str) -> Dict[str, Any]:
        symbol_info = self.get_symbol_info(symbol)
        
        result = {
            'quantity_precision': symbol_info.get('quantityPrecision', 8),
            'price_precision': symbol_info.get('pricePrecision', 8),
            'min_qty': 0.0,
            'max_qty': float('inf'),
            'step_size': 0.0,
            'tick_size': 0.0,
            'min_notional': 0.0
        }
        
        for f in symbol_info.get('filters', []):
            filter_type = f.get('filterType', '')
            
            if filter_type == 'LOT_SIZE':
                result['min_qty'] = float(f.get('minQty', 0))
                result['max_qty'] = float(f.get('maxQty', float('inf')))
                result['step_size'] = float(f.get('stepSize', 0))
                
            elif filter_type == 'PRICE_FILTER':
                result['tick_size'] = float(f.get('tickSize', 0))
                
            elif filter_type == 'MIN_NOTIONAL':
                result['min_notional'] = float(f.get('notional', f.get('minNotional', 0)))
        
        return result
    
    def round_quantity(self, symbol: str, quantity: float) -> float:
        precision = self.get_symbol_precision(symbol)
        step_size = precision['step_size']
        
        if step_size > 0:
            precision_digits = self._get_decimal_places(step_size)
            rounded = math.floor(quantity / step_size) * step_size
            return round(rounded, precision_digits)
        return round(quantity, precision['quantity_precision'])
    
    def round_price(self, symbol: str, price: float) -> float:
        precision = self.get_symbol_precision(symbol)
        tick_size = precision['tick_size']
        
        if tick_size > 0:
            precision_digits = self._get_decimal_places(tick_size)
            rounded = round(price / tick_size) * tick_size
            return round(rounded, precision_digits)
        return round(price, precision['price_precision'])
    
    def _get_decimal_places(self, value: float) -> int:
        if value == 0:
            return 0
        str_val = f"{value:.10f}".rstrip('0')
        if '.' in str_val:
            return len(str_val.split('.')[1])
        return 0
    
    def validate_quantity(self, symbol: str, quantity: float) -> tuple[bool, str]:
        precision = self.get_symbol_precision(symbol)
        
        if quantity < precision['min_qty']:
            return False, f"Quantity {quantity} is below minimum {precision['min_qty']}"
        
        if quantity > precision['max_qty']:
            return False, f"Quantity {quantity} exceeds maximum {precision['max_qty']}"
        
        step_size = precision['step_size']
        if step_size > 0:
            remainder = quantity % step_size
            if remainder > step_size * 0.0001:
                return False, f"Quantity {quantity} doesn't match step size {step_size}"
        
        return True, "Valid"
    
    def validate_order(self, symbol: str, quantity: float, price: Optional[float] = None) -> tuple[bool, str]:
        precision = self.get_symbol_precision(symbol)
        
        qty_valid, qty_msg = self.validate_quantity(symbol, quantity)
        if not qty_valid:
            return False, qty_msg
        
        if price and precision['min_notional'] > 0:
            notional = quantity * price
            if notional < precision['min_notional']:
                return False, f"Order value {notional:.2f} USDT is below minimum {precision['min_notional']} USDT"
        
        return True, "Valid"
    
    # ==================== Account Methods ====================
    
    def get_server_time(self) -> int:
        response = self._request("GET", "/v1/time")
        if isinstance(response, dict):
            return response["serverTime"]
        raise ValueError("Invalid response format")
    
    def get_account_info(self) -> Dict:
        response = self._request("GET", "/v2/account", signed=True)
        if isinstance(response, dict):
            return response
        raise ValueError("Invalid response format")
    
    def get_balance(self) -> List[Dict]:
        account = self.get_account_info()
        return account.get("assets", [])
    
    def get_usdt_balance(self) -> float:
        balances = self.get_balance()
        for b in balances:
            if b.get('asset') == 'USDT':
                return float(b.get('walletBalance', 0))
        return 0.0
    
    def get_positions(self) -> List[Dict]:
        response = self._request("GET", "/v2/positionRisk", signed=True)
        if isinstance(response, list):
            return response
        raise ValueError("Invalid response format")
    
    def get_ticker_price(self, symbol: str) -> Optional[float]:
        try:
            response = self._request("GET", "/v1/ticker/price", {"symbol": symbol})
            
            if response and isinstance(response, dict) and "price" in response:
                price_str = response.get("price")
                if price_str is not None:
                    price = float(price_str)
                    if price > 0:
                        return price
            elif response and isinstance(response, list) and len(response) > 0:
                first_item = response[0]
                if isinstance(first_item, dict) and "price" in first_item:
                    price = float(first_item["price"])
                    if price > 0:
                        return price
            
            self.logger.warning(f"Invalid price response for {symbol}")
            return None
        except Exception as e:
            self.logger.error(f"Error getting price for {symbol}: {e}")
            return None
    
    def get_klines(self, symbol: str, interval: str, limit: int = 100) -> List[List]:
        try:
            params = {"symbol": symbol, "interval": interval, "limit": limit}
            response = self._request("GET", "/v1/klines", params)
            
            if response and isinstance(response, list) and len(response) > 0:
                valid_klines = [k for k in response if isinstance(k, list) and len(k) >= 6]
                return valid_klines if valid_klines else []
            return []
        except Exception as e:
            self.logger.error(f"Error getting klines for {symbol}: {e}")
            return []
    
    def set_leverage(self, symbol: str, leverage: int) -> Dict:
        params = {"symbol": symbol, "leverage": leverage}
        response = self._request("POST", "/v1/leverage", params, signed=True)
        if isinstance(response, dict):
            return response
        raise ValueError("Invalid response format")
    
    def set_margin_type(self, symbol: str, margin_type: str) -> Dict:
        params = {"symbol": symbol, "marginType": margin_type}
        response = self._request("POST", "/v1/marginType", params, signed=True)
        if isinstance(response, dict):
            return response
        raise ValueError("Invalid response format")
    
    def place_order(self, symbol: str, side: str, order_type: str, 
                   quantity: float, price: Optional[float] = None, 
                   stop_price: Optional[float] = None, reduce_only: bool = False,
                   auto_precision: bool = True) -> Dict:
        """Place a futures order with automatic precision handling"""
        if auto_precision:
            quantity = self.round_quantity(symbol, quantity)
            if price:
                price = self.round_price(symbol, price)
            if stop_price:
                stop_price = self.round_price(symbol, stop_price)
        
        is_valid, msg = self.validate_order(symbol, quantity, price)
        if not is_valid:
            raise InvalidOrderError(msg)
        
        params = {"symbol": symbol, "side": side, "type": order_type, "quantity": quantity}
        
        if order_type == "LIMIT":
            params["timeInForce"] = "GTC"
            if price:
                params["price"] = price
        
        if order_type in ["STOP", "STOP_MARKET"] and stop_price:
            params["stopPrice"] = stop_price
        
        if reduce_only:
            params["reduceOnly"] = "true"
        
        self.logger.info(f"Placing {side} {order_type}: {quantity} {symbol} @ {price or 'MARKET'}")
        response = self._request("POST", "/v1/order", params, signed=True)
        if isinstance(response, dict):
            self.logger.info(f"Order placed: {response.get('orderId')}")
            return response
        raise ValueError("Invalid response format")
    
    def place_market_order(self, symbol: str, side: str, quantity: float, 
                          reduce_only: bool = False) -> Dict:
        return self.place_order(symbol, side, "MARKET", quantity, reduce_only=reduce_only)
    
    def place_limit_order(self, symbol: str, side: str, quantity: float, 
                         price: float, reduce_only: bool = False) -> Dict:
        return self.place_order(symbol, side, "LIMIT", quantity, price=price, reduce_only=reduce_only)
    
    def place_stop_market_order(self, symbol: str, side: str, quantity: float,
                                stop_price: float, reduce_only: bool = False) -> Dict:
        return self.place_order(symbol, side, "STOP_MARKET", quantity, 
                               stop_price=stop_price, reduce_only=reduce_only)
    
    def cancel_order(self, symbol: str, order_id: int) -> Dict:
        params = {"symbol": symbol, "orderId": order_id}
        response = self._request("DELETE", "/v1/order", params, signed=True)
        if isinstance(response, dict):
            return response
        raise ValueError("Invalid response format")
    
    def cancel_all_orders(self, symbol: str) -> Dict:
        params = {"symbol": symbol}
        response = self._request("DELETE", "/v1/allOpenOrders", params, signed=True)
        if isinstance(response, dict):
            return response
        raise ValueError("Invalid response format")
    
    def get_open_orders(self, symbol: Optional[str] = None) -> List[Dict]:
        params = {"symbol": symbol} if symbol else {}
        response = self._request("GET", "/v1/openOrders", params, signed=True)
        if isinstance(response, list):
            return response
        raise ValueError("Invalid response format")
    
    def get_order_history(self, symbol: str, limit: int = 100) -> List[Dict]:
        params = {"symbol": symbol, "limit": limit}
        response = self._request("GET", "/v1/allOrders", params, signed=True)
        if isinstance(response, list):
            return response
        raise ValueError("Invalid response format")
    
    def close_position(self, symbol: str) -> Dict:
        positions = self.get_positions()
        position = None
        
        for pos in positions:
            if pos["symbol"] == symbol and float(pos["positionAmt"]) != 0:
                position = pos
                break
        
        if not position:
            raise ValueError(f"No open position found for {symbol}")
        
        position_amt = float(position["positionAmt"])
        side = "SELL" if position_amt > 0 else "BUY"
        
        return self.place_order(
            symbol=symbol,
            side=side,
            order_type="MARKET",
            quantity=abs(position_amt),
            reduce_only=True
        )
    
    def start_price_stream(self, symbols: List[str]):
        def on_message(ws, message):
            data = json.loads(message)
            if 'data' in data:
                symbol = data['data']['s']
                price = float(data['data']['c'])
                self.price_data[symbol] = {
                    'price': price,
                    'timestamp': datetime.now(timezone.utc),
                    'volume': float(data['data']['v']),
                    'mark_price': float(data['data'].get('p', price))
                }
        
        def on_error(ws, error):
            self.logger.error(f"WebSocket error: {error}")
        
        def on_close(ws, close_status_code, close_msg):
            self.logger.info("WebSocket closed")
        
        stream_names = [f"{s.lower()}@ticker" for s in symbols]
        stream_url = f"wss://fstream.binancefuture.com/stream?streams={'/'.join(stream_names)}"
        
        ws = websocket.WebSocketApp(stream_url, on_message=on_message, on_error=on_error, on_close=on_close)
        
        ws_thread = threading.Thread(target=ws.run_forever, daemon=True)
        ws_thread.start()
        
        self.ws_connections['price_stream'] = ws
        self.logger.info(f"Price stream started for {len(symbols)} symbols")
    
    def get_latest_price(self, symbol: str) -> Optional[float]:
        if symbol in self.price_data:
            return self.price_data[symbol]['price']
        return None
    
    def get_funding_rate(self, symbol: str) -> Dict:
        response = self._request("GET", "/v1/premiumIndex", {"symbol": symbol})
        if isinstance(response, dict):
            return {
                'funding_rate': float(response.get('lastFundingRate', 0)),
                'next_funding_time': response.get('nextFundingTime', 0),
                'mark_price': float(response.get('markPrice', 0))
            }
        raise ValueError("Invalid response format")
    
    def get_position(self, symbol: str) -> Optional[Dict]:
        positions = self.get_positions()
        for pos in positions:
            if pos["symbol"] == symbol and float(pos.get("positionAmt", 0)) != 0:
                return pos
        return None
    
    def get_current_price(self, symbol: str) -> Optional[float]:
        return self.get_ticker_price(symbol)
    
    def stop_all_streams(self):
        for ws in self.ws_connections.values():
            ws.close()
        self.ws_connections.clear()
        self.logger.info("All streams stopped")


# Backwards compatibility alias
BinanceFuturesTestnetAPI = BinanceFuturesAPI


if __name__ == "__main__":
    api = BinanceFuturesAPI()
    
    try:
        server_time = api.get_server_time()
        print(f"Server time: {datetime.fromtimestamp(server_time/1000)}")
        
        account = api.get_account_info()
        print(f"Can trade: {account.get('canTrade', False)}")
        
        balances = api.get_balance()
        for balance in balances:
            if float(balance['walletBalance']) > 0:
                print(f"{balance['asset']}: {balance['walletBalance']}")
        
        btc_price = api.get_ticker_price("BTCUSDT")
        if btc_price:
            print(f"BTC Price: ${btc_price:,.2f}")
        
        precision = api.get_symbol_precision("BTCUSDT")
        print(f"BTCUSDT: step={precision['step_size']}, tick={precision['tick_size']}")
        
        test_qty = 0.123456789
        rounded_qty = api.round_quantity("BTCUSDT", test_qty)
        print(f"Quantity rounding: {test_qty} -> {rounded_qty}")
        
        funding = api.get_funding_rate("BTCUSDT")
        print(f"Funding rate: {funding['funding_rate']:.6f}")
        
        positions = api.get_positions()
        open_positions = [p for p in positions if float(p['positionAmt']) != 0]
        print(f"Open positions: {len(open_positions)}")
        
    except Exception as e:
        print(f"Error: {e}")
        import traceback
        traceback.print_exc()
