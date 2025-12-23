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
        now = time.time()
        if api_name in self.last_call_time:
            elapsed = now - self.last_call_time[api_name]
            if elapsed < self.min_call_interval:
                time.sleep(self.min_call_interval - elapsed)
        self.last_call_time[api_name] = time.time()

    def _retry_call(self, func, *args, max_retries=3, **kwargs):
        for attempt in range(max_retries):
            try:
                return func(*args, **kwargs)
            except Exception as e:
                self.logger.warning(f"API 실패({attempt+1}/{max_retries}): {e}")
                if attempt < max_retries - 1:
                    time.sleep(1 * (attempt + 1))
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

    def get_ohlcv(self, ticker: str, interval: str = "minute5", count: int = 20):
        self._rate_limit("get_ohlcv")
        try:
            return self._retry_call(pyupbit.get_ohlcv, ticker, interval=interval, count=count)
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
