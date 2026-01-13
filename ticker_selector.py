"""Exchange metadata, public candle retrieval and descriptive statistics."""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Dict, List, Optional, Tuple
import time
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
import pyupbit
import requests

from ohlcv_timegrid import normalize_ohlcv_time_grid
from upbit_rate_limiter import acquire_slot

API_SINGLE_LIMIT = DEFAULT_OHLCV_COUNT = 200
MAX_OHLCV_COUNT = 2000
KST_TZ = ZoneInfo("Asia/Seoul")
EXCLUDE_TICKERS = set()
MARKET_INFO_CACHE_TTL_SEC = 60
_korean_names = {}
_warning_tickers = set()
_market_info_loaded_at = 0
_market_info_last_error = ""


def _load_market_info():
    """업비트 마켓 정보 로드 (한글명, 유의 종목)"""
    global _korean_names, _warning_tickers
    if _korean_names:
        return
    try:
        res = requests.get("https://api.upbit.com/v1/market/all?isDetails=true", timeout=5)
        for m in res.json():
            ticker = m["market"]
            _korean_names[ticker] = m["korean_name"]

            # 유의 종목 (warning=true)
            event = m.get("market_event", {})
            if event.get("warning") is True:
                _warning_tickers.add(ticker)
    except Exception:
        pass


def get_korean_name(ticker: str) -> str:
    """종목 코드를 한글명으로 변환"""
    _load_market_info()
    return _korean_names.get(ticker, ticker)


def is_warning_ticker(ticker: str) -> bool:
    """유의종목 여부 확인 (거래지원 종료 등)"""
    _load_market_info()
    return ticker in _warning_tickers


def _respect_rate_limit():
    global _last_call_ts
    now = time.time()
    elapsed = now - _last_call_ts
    if elapsed < RATE_LIMIT_SEC:
        time.sleep(RATE_LIMIT_SEC - elapsed)
    _last_call_ts = time.time()


def fetch_ohlcv_minutes_via_http(
    ticker: str,
    minutes: int,
    count: int = 200,
    max_retries: int = 3,
) -> Optional[pd.DataFrame]:
    """
    Upbit public candles API를 직접 호출해 OHLCV를 DataFrame으로 변환.
    pyupbit.get_ohlcv()가 빈 DF(len=0)로 떨어지는 경우의 원인(429/5xx/본문)을 로깅하기 위함.
    """
    url = f"https://api.upbit.com/v1/candles/minutes/{minutes}"
    params = {"market": ticker, "count": int(min(count, 200))}

    last_err: Optional[str] = None
    for attempt in range(max_retries):
        try:
            _respect_rate_limit()
            r = requests.get(url, params=params, timeout=5)
            if r.status_code == 200:
                data = r.json()
                if not isinstance(data, list) or len(data) == 0:
                    last_err = f"empty_body_or_not_list len={len(data) if isinstance(data, list) else 'NA'}"
                    time.sleep(0.2)
                    continue

                rows = []
                for it in reversed(data):  # 오래된 것부터
                    rows.append(
                        {
                            "open": float(it["opening_price"]),
                            "high": float(it["high_price"]),
                            "low": float(it["low_price"]),
                            "close": float(it["trade_price"]),
                            "volume": float(it["candle_acc_trade_volume"]),
                        }
                    )
                idx = pd.to_datetime([it["candle_date_time_kst"] for it in reversed(data)])
                df = pd.DataFrame(rows, index=idx)
                df.index.name = "time"
                return df

            # 비정상 상태코드 로깅 (429 등)
            body = (r.text or "").replace("\n", " ")[:200]
            last_err = f"http_{r.status_code} body={body}"
            if r.status_code == 429:
                # rate limit이면 점진적 백오프
                time.sleep(0.5 + attempt * 0.5)
                continue
            time.sleep(0.2)
        except Exception as e:
            last_err = f"exception {e}"
            time.sleep(0.2)

    print(f"[KULLA] {get_korean_name(ticker)}({ticker}) df{minutes} HTTP 조회 실패: {last_err}")
    return None


def fetch_ohlcv(ticker: str, count: int = MAX_OHLCV_COUNT) -> Optional[pd.DataFrame]:
    count = min(count, MAX_OHLCV_COUNT)
    last_err = None
    # 1) pyupbit로 1차 시도 (빠름). 실패/빈DF면 재시도.
    for attempt in range(3):
        try:
            _respect_rate_limit()
            df = pyupbit.get_ohlcv(ticker, interval="minute5", count=count)
            if df is None or len(df) == 0:
                last_err = "pyupbit_empty_df"
                time.sleep(0.2)
                continue
            return df
        except Exception as e:
            last_err = e
            # pyupbit는 내부적으로 requests를 쓰며, 429/일시 장애면 빈DF 또는 예외가 날 수 있음
            time.sleep(0.2 + attempt * 0.2)

    # 2) HTTP 직접 호출로 폴백 (상태코드/본문 로깅 + 429 백오프)
    df_http = fetch_ohlcv_minutes_via_http(ticker, minutes=5, count=count, max_retries=3)
    if df_http is not None and len(df_http) > 0:
        return df_http

    if last_err:
        print(f"[WARN] OHLCV fetch 실패 {ticker}: {last_err}")
    return None


def _fetch_all_tickers() -> List[dict]:
    """모든 KRW 마켓 종목 정보를 한 번에 가져옴"""
    try:
        res = requests.get(
            "https://api.upbit.com/v1/ticker/all?quote_currencies=KRW",
            timeout=10
        )
        return [t for t in res.json() if t["market"] not in EXCLUDE_TICKERS]
    except Exception:
        return []


def top_turnover(limit: int) -> List[str]:
    """거래대금 상위 종목 선정 (acc_trade_price 기준)"""
    tickers = _fetch_all_tickers()
    scored = [(t.get("acc_trade_price", 0), t["market"]) for t in tickers]
    scored.sort(key=lambda x: x[0], reverse=True)
    return [t for _, t in scored[:limit]]


def top_risers(limit: int) -> List[str]:
    """오늘 상승률 상위 종목 선정 (signed_change_rate 기준)"""
    tickers = _fetch_all_tickers()
    scored = [(t.get("signed_change_rate", 0), t["market"]) for t in tickers]
    scored.sort(key=lambda x: x[0], reverse=True)
    return [t for _, t in scored[:limit]]
