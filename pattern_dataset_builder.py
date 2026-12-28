"""Historical research example. Only previous candles contribute predictors."""
from datetime import datetime
from typing import Dict, List, Optional


def candle_features(row) -> Dict[str, float]:
    open_, close, high, low = map(float, (row["open"], row["close"], row["high"], row["low"]))
    body = close - open_
    body_pct = abs(body) / open_ if open_ else 0.0
    rng = high - low
    rng = rng if rng > 0 else 1e-9
    upper = (high - max(open_, close)) / rng
    lower = (min(open_, close) - low) / rng
    return {
        "bull": 1.0 if close > open_ else 0.0,
        "bear": 1.0 if close < open_ else 0.0,
        "body_pct": body_pct,
        "range_pct": rng / open_ if open_ else 0.0,
        "upper_ratio": upper,
        "lower_ratio": lower,
    }


def ma_slope(series, idx: int) -> Optional[float]:
    if idx < 1 or series.iloc[idx - 1] <= 0:
        return None
    return (series.iloc[idx] - series.iloc[idx - 1]) / series.iloc[idx - 1]


def extract_records(
    ticker: str,
    df,
    gain_threshold: float,
) -> List[dict]:
    if not df.index.is_monotonic_increasing or not df.index.is_unique:
        raise ValueError("expected unique chronological candles")
    records: List[dict] = []
    ma5 = df["close"].ewm(span=5, adjust=False).mean()
    ma10 = df["close"].ewm(span=10, adjust=False).mean()

    for i in range(2, len(df)):
        curr = df.iloc[i]
        if not curr.get("_actual_candle", True):
            continue
        gain_pct = (float(curr["close"]) - float(curr["open"])) / float(curr["open"])
        label = 1 if gain_pct >= gain_threshold else 0

        prev1 = df.iloc[i - 1]
        prev2 = df.iloc[i - 2]
        f_prev2 = candle_features(prev2)
        f_prev1 = candle_features(prev1)

        slope5_prev1 = ma_slope(ma5, i - 1)
        slope10_prev1 = ma_slope(ma10, i - 1)

        ts: datetime = df.index[i].to_pydatetime()
        rec = {
            "ticker": ticker,
            "timestamp": ts.isoformat(),
            "label": label,
            "gain_pct": gain_pct,
            # 캔들 패턴
            "prev2_bull": f_prev2["bull"],
            "prev2_bear": f_prev2["bear"],
            "prev2_body_pct": f_prev2["body_pct"],
            "prev2_range_pct": f_prev2["range_pct"],
            "prev2_upper_ratio": f_prev2["upper_ratio"],
            "prev2_lower_ratio": f_prev2["lower_ratio"],
            "prev1_bull": f_prev1["bull"],
            "prev1_bear": f_prev1["bear"],
            "prev1_body_pct": f_prev1["body_pct"],
            "prev1_range_pct": f_prev1["range_pct"],
            "prev1_upper_ratio": f_prev1["upper_ratio"],
            "prev1_lower_ratio": f_prev1["lower_ratio"],
            # 이동평균선 기울기
            "slope5_prev1": slope5_prev1 if slope5_prev1 is not None else 0.0,
            "slope10_prev1": slope10_prev1 if slope10_prev1 is not None else 0.0,
        }
        records.append(rec)
    return records
