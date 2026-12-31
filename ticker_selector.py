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


def _candle_metrics(row: pd.Series) -> Dict[str, float]:
    o = float(row["open"])
    h = float(row["high"])
    l = float(row["low"])
    c = float(row["close"])
    v = float(row["volume"])
    value = float(row.get("value", c * v))
    if not np.isfinite(value) or value <= 0:
        value = c * v

    rng = max(h - l, 1e-12)
    body = c - o
    upper = max(0.0, h - max(o, c))
    lower = max(0.0, min(o, c) - l)
    return {
        "open": o,
        "high": h,
        "low": l,
        "close": c,
        "volume": v,
        "value_krw": value,
        "range": rng,
        "range_pct": (rng / o * 100.0) if o > 0 else 0.0,
        "body": body,
        "body_pct": (body / o * 100.0) if o > 0 else 0.0,
        "body_abs_pct": (abs(body) / o * 100.0) if o > 0 else 0.0,
        "body_range": abs(body) / rng,
        "upper_range": upper / rng,
        "lower_range": lower / rng,
        "close_pos": (c - l) / rng,
    }


def _atr_pct(df: pd.DataFrame, n: int = 14) -> pd.Series:
    high = df["high"]
    low = df["low"]
    close = df["close"]
    prev_close = close.shift(1)
    tr = pd.concat(
        [(high - low), (high - prev_close).abs(), (low - prev_close).abs()],
        axis=1,
    ).max(axis=1)
    atr = tr.rolling(n).mean()
    return (atr / close * 100.0)


def _round_float(value: Any, ndigits: int = 4) -> Any:
    try:
        if value is None:
            return None
        f = float(value)
        if not np.isfinite(f):
            return None
        return round(f, ndigits)
    except Exception:
        return value


def _json_ready_features(payload: Optional[Dict[str, Any]]) -> Dict[str, Any]:
    if not payload:
        return {}
    out: Dict[str, Any] = {}
    for key, value in payload.items():
        if isinstance(value, (bool, np.bool_)):
            out[key] = bool(value)
        elif isinstance(value, (np.integer,)):
            out[key] = int(value)
        elif isinstance(value, (np.floating, float, int)):
            out[key] = _round_float(value)
        elif isinstance(value, (datetime, pd.Timestamp)):
            out[key] = str(value)
        elif isinstance(value, dict):
            out[key] = _json_ready_features(value)
        else:
            out[key] = value
    return out


def _minutes_from_kst_open(ts: Any) -> Optional[int]:
    try:
        stamp = pd.Timestamp(ts)
        if pd.isna(stamp):
            return None
        if stamp.tzinfo is not None:
            stamp = stamp.tz_convert("Asia/Seoul").tz_localize(None)
        open_day = stamp.date()
        if stamp.hour < 9:
            open_day = (stamp - pd.Timedelta(days=1)).date()
        kst_open = pd.Timestamp(datetime(open_day.year, open_day.month, open_day.day, 9, 0))
        return int((stamp - kst_open).total_seconds() // 60)
    except Exception:
        return None


def _coerce_kst_timestamp(stamp: Optional[Any] = None) -> pd.Timestamp:
    if stamp is None:
        return pd.Timestamp.now(tz=KST_TZ).tz_localize(None)
    ts = pd.Timestamp(stamp)
    if ts.tzinfo is not None:
        return ts.tz_convert("Asia/Seoul").tz_localize(None)
    return ts


def _load_market_info(force: bool = False) -> bool:
    """업비트 마켓 정보 로드 (한글명, 유의 종목)"""
    global _korean_names, _warning_tickers, _market_info_loaded_at, _market_info_last_error
    now = time.time()
    if (
        not force
        and _korean_names
        and now - float(_market_info_loaded_at or 0.0) < MARKET_INFO_CACHE_TTL_SEC
    ):
        return True
    try:
        _respect_rate_limit()
        res = requests.get("https://api.upbit.com/v1/market/all?isDetails=true", timeout=5)
        res.raise_for_status()
        payload = res.json()
        if not isinstance(payload, list) or not payload:
            raise ValueError("invalid_or_empty_market_payload")
        names: Dict[str, str] = {}
        warnings = set()
        for m in payload:
            if not isinstance(m, dict):
                raise ValueError("invalid_market_row")
            ticker = str(m.get("market") or "")
            if not ticker:
                raise ValueError("market_code_missing")
            names[ticker] = str(m.get("korean_name") or ticker)

            # 유의 종목 (warning=true)
            event = m.get("market_event", {})
            # Caution flags describe market activity; they are not trading warnings.
            if event.get("warning") is True:
                warnings.add(ticker)
        _korean_names = names
        _warning_tickers = warnings
        _market_info_loaded_at = now
        _market_info_last_error = ""
        return True
    except Exception as exc:
        _market_info_last_error = f"{type(exc).__name__}:{exc}"
        return False


def get_korean_name(ticker: str) -> str:
    """종목 코드를 한글명으로 변환"""
    _load_market_info()
    return _korean_names.get(ticker, ticker)


def get_warning_ticker_status(ticker: str, *, force: bool = False) -> Tuple[bool, bool, str]:
    """Return trading-warning status and readiness for a production buy gate."""
    loaded = _load_market_info(force=force)
    if not loaded:
        return False, False, _market_info_last_error or "market_info_unavailable"
    if ticker in _warning_tickers:
        return True, True, "warning_ticker"
    return False, True, "warning_check_ok"


def is_warning_ticker(ticker: str, *, force: bool = False, fail_closed: bool = True) -> bool:
    """업비트 거래유의종목(warning=true) 지정 여부를 확인한다.

    Production callers fail closed when the detailed market list cannot be
    verified. Order paths should also pass ``force=True`` to avoid a stale
    warning cache at the last mile.
    """
    warning, ready, _ = get_warning_ticker_status(ticker, force=force)
    if not ready:
        return bool(fail_closed)
    return warning


def build_universe(ranked, watchlist=(), *, audit=None):
    """Check current KRW listings before requesting candles. No private watchlist."""
    ranked = list(ranked)
    universe = dict.fromkeys([*ranked, *watchlist])
    refresh = any(t not in _korean_names for t in ranked)
    if not _load_market_info(force=refresh):
        if audit is not None:
            audit["market_info_unavailable"] = True
        return []
    selected, unlisted, warnings = [], [], []
    for ticker in universe:
        if ticker not in _korean_names or not ticker.startswith("KRW-"):
            unlisted.append(ticker)
        elif ticker in _warning_tickers:
            warnings.append(ticker)
        else:
            selected.append(ticker)
    if audit is not None:
        audit.update(market_info_unavailable=False, unlisted_tickers=unlisted, warnings=warnings)
    return selected


def _respect_rate_limit():
    # Global limiter shared by multiple runner processes.
    acquire_slot()


def fetch_ohlcv_minutes_via_http(
    ticker: str,
    minutes: int,
    count: int = API_SINGLE_LIMIT,
    max_retries: int = 3,
    to: Optional[str] = None,
) -> Optional[pd.DataFrame]:
    """
    Upbit public candles API를 직접 호출해 OHLCV를 DataFrame으로 변환.
    pyupbit.get_ohlcv()가 빈 DF(len=0)로 떨어지는 경우의 원인(429/5xx/본문)을 로깅하기 위함.

    Args:
        to: ISO8601 형식 (예: '2026-01-21T21:00:00') - 해당 시각 이전 데이터 조회
    """
    url = f"https://api.upbit.com/v1/candles/minutes/{minutes}"
    params = {"market": ticker, "count": int(min(count, API_SINGLE_LIMIT))}
    if to:
        params["to"] = to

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
                            "trade_value": float(it.get("candle_acc_trade_price") or 0.0),
                        }
                    )
                idx = pd.to_datetime(
                    [it["candle_date_time_kst"] for it in reversed(data)],
                    format="%Y-%m-%dT%H:%M:%S",
                    errors="coerce",
                )
                if idx.isna().any():
                    # Fallback for unexpected timestamp variants from API.
                    idx = pd.to_datetime([it["candle_date_time_kst"] for it in reversed(data)], errors="coerce")
                df = pd.DataFrame(rows, index=idx)
                df.index.name = "time"
                dense_end: Any = datetime.now()
                if to:
                    parsed_to = pd.Timestamp(to)
                    if parsed_to.tzinfo is None:
                        parsed_to = parsed_to.tz_localize("UTC")
                    dense_end = parsed_to.tz_convert(KST_TZ).tz_localize(None)
                return normalize_ohlcv_time_grid(
                    df,
                    minutes=minutes,
                    end=dense_end,
                    limit=count,
                )

            # 비정상 상태코드 로깅 (429 등)
            body = (r.text or "").replace("\n", " ")[:200]
            last_err = f"http_{r.status_code} body={body}"
            if r.status_code == 429:
                # rate limit이면 1초 쉬고 재시도 (최대 3회)
                time.sleep(1.0)
                continue
            time.sleep(0.2)
        except Exception as e:
            last_err = f"exception {e}"
            time.sleep(0.2)

    print(f"[KULLA] {get_korean_name(ticker)}({ticker}) df{minutes} HTTP 조회 실패: {last_err}")
    return None


def _drop_incomplete_last_candle(df: pd.DataFrame, minutes: int = 5) -> pd.DataFrame:
    """실제 경과시간 기준으로 완성된 캔들만 남긴다."""
    try:
        if df is None or len(df) == 0:
            return df
        now = pd.Timestamp.now(tz=KST_TZ).tz_localize(None)
        index = pd.to_datetime(df.index, errors="coerce")
        if getattr(index, "tz", None) is not None:
            index = index.tz_convert(KST_TZ).tz_localize(None)
        return df.loc[(index + pd.Timedelta(minutes=minutes)) <= now]
    except Exception:
        return df


def fetch_ohlcv(ticker: str, count: int = DEFAULT_OHLCV_COUNT) -> Optional[pd.DataFrame]:
    """
    5분봉 OHLCV 데이터를 가져옴. count > 200이면 페이지네이션으로 여러 번 요청.
    Rate limit: 전역 1초 10건(프로세스 간 공유 limiter)
    """
    count = min(count, MAX_OHLCV_COUNT)

    # count <= 200이면 단일 요청
    if count <= API_SINGLE_LIMIT:
        df = _fetch_ohlcv_single(ticker, count)
        dense = normalize_ohlcv_time_grid(
            df,
            minutes=5,
            end=datetime.now(),
            limit=count + 1,
        )
        completed = _drop_incomplete_last_candle(dense, minutes=5)
        return completed.tail(count) if completed is not None else None

    # count > 200이면 페이지네이션으로 여러 번 요청 후 병합
    dfs = []
    remaining = count
    to_time = None  # 첫 요청은 현재 시각부터

    while remaining > 0:
        fetch_count = min(remaining, API_SINGLE_LIMIT)
        df_part = _fetch_ohlcv_single(ticker, fetch_count, to_time)

        if df_part is None or len(df_part) == 0:
            break

        dfs.append(df_part)
        remaining -= len(df_part)

        # 다음 요청을 위해 가장 오래된 캔들 시각 - 1분을 to로 설정 (KST -> UTC 변환)
        oldest_time = df_part.index[0]
        oldest_utc = oldest_time - pd.Timedelta(hours=9, minutes=1)  # KST -> UTC 변환 + 1분 전
        to_time = oldest_utc.strftime("%Y-%m-%dT%H:%M:%S")

        if len(df_part) < fetch_count:
            # 더 이상 데이터가 없음
            break

    if not dfs:
        return None

    # 오래된 것부터 최신 순으로 병합
    result = pd.concat(dfs[::-1])
    result = result[~result.index.duplicated(keep='last')]
    result = result.sort_index()
    result = normalize_ohlcv_time_grid(
        result,
        minutes=5,
        end=datetime.now(),
        limit=count + 1,
    )
    completed = _drop_incomplete_last_candle(result, minutes=5)
    return completed.tail(count) if completed is not None else None


def _fetch_ohlcv_single(ticker: str, count: int, to: Optional[str] = None) -> Optional[pd.DataFrame]:
    """단일 요청으로 OHLCV 가져오기 (최대 200개)"""
    count = min(count, API_SINGLE_LIMIT)
    last_err = None

    # 1) pyupbit로 1차 시도 (빠름). 실패/빈DF면 재시도. (to 미지원이므로 to 없을 때만)
    if to is None:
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
                time.sleep(0.2 + attempt * 0.2)

    # 2) HTTP 직접 호출로 폴백 (to 파라미터 지원)
    df_http = fetch_ohlcv_minutes_via_http(ticker, minutes=5, count=count, max_retries=3, to=to)
    if df_http is not None and len(df_http) > 0:
        return df_http

    if last_err:
        print(f"[WARN] OHLCV fetch 실패 {ticker}: {last_err}")
    return None


def _fetch_all_tickers() -> List[dict]:
    """모든 KRW 마켓 종목 정보를 한 번에 가져옴"""
    try:
        _respect_rate_limit()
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


def _current_krw_tick_size(price: float) -> float:
    """2025-07-31 이후 Upbit KRW 마켓 호가 단위."""
    if price >= 2_000_000:
        return 1000.0
    if price >= 1_000_000:
        return 1000.0
    if price >= 500_000:
        return 500.0
    if price >= 100_000:
        return 100.0
    if price >= 50_000:
        return 50.0
    if price >= 10_000:
        return 10.0
    if price >= 5_000:
        return 5.0
    if price >= 1_000:
        return 1.0
    if price >= 100:
        return 1.0
    if price >= 10:
        return 0.1
    if price >= 1:
        return 0.01
    if price >= 0.1:
        return 0.001
    if price >= 0.01:
        return 0.0001
    if price >= 0.001:
        return 0.00001
    if price >= 0.0001:
        return 0.000001
    if price >= 0.00001:
        return 0.0000001
    return 0.00000001


def _candle_value_series(df: pd.DataFrame) -> pd.Series:
    if "trade_value" in df.columns:
        return df["trade_value"].astype(float)
    if "value" in df.columns:
        return df["value"].astype(float)
    return df["close"].astype(float) * df["volume"].astype(float)


def _normalize_kst_naive_time(ts: Any) -> Optional[pd.Timestamp]:
    try:
        stamp = pd.Timestamp(ts)
        if pd.isna(stamp):
            return None
        if stamp.tzinfo is None:
            return stamp.tz_localize(None)
        return stamp.tz_convert(KST_TZ).tz_localize(None)
    except Exception:
        return None


def _kst_time_to_utc_ms(ts: Any) -> Optional[int]:
    try:
        stamp = pd.Timestamp(ts)
        if pd.isna(stamp):
            return None
        if stamp.tzinfo is None:
            aware = stamp.tz_localize(KST_TZ)
        else:
            aware = stamp.tz_convert(KST_TZ)
        return int(aware.tz_convert(timezone.utc).timestamp() * 1000)
    except Exception:
        return None


def _pct_change_pct(curr: Any, prev: Any) -> Optional[float]:
    try:
        curr_f = float(curr)
        prev_f = float(prev)
        if not np.isfinite(curr_f) or not np.isfinite(prev_f) or prev_f <= 0:
            return None
        return (curr_f / prev_f - 1.0) * 100.0
    except Exception:
        return None
