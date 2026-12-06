"""Market data and order reads only. No credentials or order writes."""
from datetime import datetime
import logging
import time
from typing import Dict, Iterable, Optional

import pandas as pd
import pyupbit
import requests
from ohlcv_timegrid import interval_minutes, normalize_ohlcv_time_grid
from upbit_rate_limiter import acquire_slot


class UpbitAPI:
    def __init__(self, query_client=None, logger=None):
        self.upbit = query_client
        self.logger = logger or logging.getLogger(__name__)


    def _rate_limit(self, api_name: str):
        _ = api_name
        # Global limiter shared by all bot processes/runners.
        acquire_slot()

    def _is_rate_limited_error(self, err: Exception) -> bool:
        msg = str(err).lower()
        if "too many api requests" in msg:
            return True
        if "too many requests" in msg:
            return True
        if "rate limit" in msg:
            return True
        if "429" in msg:
            return True
        return False

    def _retry_call(self, func, *args, max_retries=3, **kwargs):
        """Retry read/idempotent API calls only.

        Order placement methods deliberately bypass this helper because a lost
        response does not prove the exchange rejected the order.
        """
        func_name = getattr(func, '__name__', str(func))
        for attempt in range(max_retries):
            # 첫 시도는 호출자에서 이미 슬롯을 확보했으므로,
            # 재시도부터만 추가 슬롯을 확보한다.
            if attempt > 0:
                self._rate_limit(f"{func_name}.retry")
            try:
                return func(*args, **kwargs)
            except Exception as e:
                # 티커 코드 추출 (첫 번째 인자 또는 kwargs의 ticker)
                ticker = None
                if args and isinstance(args[0], str) and args[0].startswith("KRW-"):
                    ticker = args[0]
                elif 'ticker' in kwargs:
                    ticker = kwargs['ticker']

                # 함수명과 인자를 포함한 상세 로그
                args_str = ', '.join([str(a) for a in args[:2]])  # 처음 2개 인자만 표시
                kwargs_str = ', '.join([f"{k}={v}" for k, v in list(kwargs.items())[:2]])  # 처음 2개만 표시
                params = ', '.join(filter(None, [args_str, kwargs_str]))

                # "Code not found" 에러인 경우 티커를 명확히 표시
                error_msg = str(e)
                rate_limited = self._is_rate_limited_error(e)
                if "Code not found" in error_msg or "not found" in error_msg.lower():
                    if ticker:
                        self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name} - 티커 코드 없음: {ticker} ({e})")
                    else:
                        self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name}({params}) - {e}")
                else:
                    self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name}({params}) - {e}")

                if attempt < max_retries - 1:
                    if rate_limited:
                        wait_sec = 1.2 * (attempt + 1)
                        self.logger.warning(
                            f"429/RateLimit 감지: {func_name} 재시도 전 {wait_sec:.1f}s 대기"
                        )
                    else:
                        wait_sec = 1.0 * (attempt + 1)
                    time.sleep(wait_sec)
                else:
                    raise

    def get_current_price(self, ticker: str) -> Optional[float]:
        self._rate_limit("get_current_price")
        try:
            price = self._retry_call(pyupbit.get_current_price, ticker)
            return float(price) if price else None
        except Exception as e:
            self.logger.error(f"현재가 조회 실패: {e}")
            return None

    def get_current_prices(self, tickers: Iterable[str]) -> Dict[str, float]:
        """Fetch multiple public ticker prices in one rate-limited request."""
        markets = list(dict.fromkeys(str(ticker) for ticker in tickers if ticker))
        if not markets:
            return {}
        self._rate_limit("get_current_prices")
        try:
            result = self._retry_call(pyupbit.get_current_price, markets)
            if isinstance(result, dict):
                prices = {}
                for ticker, value in result.items():
                    try:
                        price = float(value)
                    except (TypeError, ValueError):
                        continue
                    if price > 0.0:
                        prices[str(ticker)] = price
                return prices
            if len(markets) == 1 and result:
                return {markets[0]: float(result)}
        except Exception as e:
            self.logger.error(f"복수 현재가 조회 실패: {e}")
        return {}

    def get_orderbook(self, ticker: str) -> Optional[Dict]:
        self._rate_limit("get_orderbook")
        try:
            ob = self._retry_call(pyupbit.get_orderbook, ticker=ticker)
            if isinstance(ob, list):
                return ob[0] if ob else None
            elif isinstance(ob, dict):
                return ob
            else:
                self.logger.error(f"잘못된 호가창 타입: {type(ob)}")
                return None
        except Exception as e:
            self.logger.error(f"호가창 조회 실패: {e}")
            return None

    def get_ohlcv(self, ticker: str, interval: str = "minute5", count: int = 20, to=None):
        self._rate_limit("get_ohlcv")
        try:
            kwargs = {"interval": interval, "count": count}
            if to is not None:
                kwargs["to"] = to
            frame = self._retry_call(pyupbit.get_ohlcv, ticker, **kwargs)
            minutes = interval_minutes(interval)
            if minutes is None:
                return frame
            end = datetime.now()
            if to is not None:
                # pyupbit's `to` parameter is UTC even though returned indices are KST.
                end = pd.Timestamp(to)
                if end.tzinfo is None:
                    end = end.tz_localize("UTC")
                end = end.tz_convert("Asia/Seoul").tz_localize(None)
            return normalize_ohlcv_time_grid(
                frame,
                minutes=minutes,
                end=end,
                limit=count,
            )
        except Exception as e:
            self.logger.error(f"OHLCV 조회 실패: {e}")
            return None

    def _order_query(self, endpoint: str, params: dict):
        # Older pyupbit sends signed GET parameters in the body; Upbit can
        # reject that request before an order status ever reaches the bot.
        response = requests.get(
            "https://api.upbit.com/v1/" + endpoint, params=params,
            headers=self.upbit._request_headers(params), timeout=(2, 5), allow_redirects=False,
        )
        response.raise_for_status()
        if response.status_code != 200:
            raise ValueError(f"unexpected order query HTTP {response.status_code}")
        return response.json()

    def get_order(self, uuid: str) -> Optional[Dict | list]:
        # Existing TP recovery callers pass a KRW market to list open orders.
        if uuid.startswith("KRW-"):
            return self.get_orders(uuid, state="wait")
        self._rate_limit("get_order")
        try:
            order = self._retry_call(self._order_query, "order", {"uuid": uuid})
            if (not isinstance(order, dict) or order.get("uuid") != uuid
                or order.get("state") not in {"wait", "watch", "cancel", "done"}
                or order.get("executed_volume") is None):
                raise ValueError("incomplete or mismatched order response")
            return order
        except Exception as e:
            self.logger.error(f"주문 조회 실패: {e}")
            return None

    def get_orders(self, ticker: str, state: str = "wait") -> Optional[list]:
        """Return recent orders for reconciliation after an ambiguous response."""
        self._rate_limit("get_orders")
        try:
            if state not in {"wait", "watch", "done", "cancel"}:
                raise ValueError(f"unsupported order state: {state}")
            endpoint = "orders/open" if state in {"wait", "watch"} else "orders/closed"
            orders = self._retry_call(self._order_query, endpoint, {
                "market": ticker, "state": state, "limit": 100, "order_by": "desc",
            })
            if not isinstance(orders, list) or not all(
                isinstance(o, dict) and o.get("market") == ticker and o.get("state") == state
                and o.get("uuid") for o in orders
            ):
                raise ValueError("invalid or mismatched order list")
            return orders
        except Exception as e:
            self.logger.error(f"주문 목록 조회 실패({ticker}, state={state}): {e}")
            return None
