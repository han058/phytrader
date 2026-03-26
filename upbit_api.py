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
        acquire_slot(10)

    def _retry_call(self, func, *args, max_retries=3, **kwargs):
        func_name = getattr(func, '__name__', str(func))
        for attempt in range(max_retries):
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
                if "Code not found" in error_msg or "not found" in error_msg.lower():
                    if ticker:
                        self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name} - 티커 코드 없음: {ticker} ({e})")
                    else:
                        self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name}({params}) - {e}")
                else:
                    self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {func_name}({params}) - {e}")

                if attempt < max_retries - 1:
                    base_delay = min(5.0, 0.6 * (2 ** attempt))
                    jitter = random.uniform(0.0, 0.25 * (attempt + 1))
                    time.sleep(base_delay + jitter)
                else:
                    raise

    def get_current_price(self, ticker: str) -> Optional[float]:
        self._rate_limit("get_current_price")
        now_ts = time.time()
        cached = self._price_cache.get(ticker)
        if cached:
            cached_ts, cached_price = cached
            if (now_ts - float(cached_ts)) <= self._price_cache_ttl_sec:
                return float(cached_price)
        try:
            price = self._retry_call(pyupbit.get_current_price, ticker)
            if price:
                price_f = float(price)
                self._price_cache[ticker] = (now_ts, price_f)
                return price_f
            return None
        except Exception as e:
            self.logger.error(f"현재가 조회 실패: {e}")
            # 짧은 구간에서 조회 실패 시 직전 캐시를 폴백으로 사용
            if cached:
                cached_ts, cached_price = cached
                if (now_ts - float(cached_ts)) <= 8.0:
                    return float(cached_price)
            return None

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
            return self._retry_call(pyupbit.get_ohlcv, ticker, **kwargs)
        except Exception as e:
            self.logger.error(f"OHLCV 조회 실패: {e}")
            return None

    def get_order(self, uuid: str) -> Optional[Dict]:
        self._rate_limit("get_order")
        try:
            return self._retry_call(self.upbit.get_order, uuid)
        except Exception as e:
            self.logger.error(f"주문 조회 실패: {e}")
            return None
