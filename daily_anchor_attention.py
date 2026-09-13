"""Session-aware OHLCV validation and cache serialization."""
from dataclasses import dataclass
import json
from pathlib import Path
from typing import Mapping, Any

import numpy as np
import pandas as pd

KST = "Asia/Seoul"
CACHE_PATH = Path("cache/daily.json")
VERSION = "example-v1"


@dataclass(frozen=True)
class AnchorAttentionConfig:
    history_days: int = 200


def kst(value=None) -> pd.Timestamp:
    value = pd.Timestamp.now(tz=KST) if value is None else pd.Timestamp(value)
    return value.tz_localize(KST) if value.tzinfo is None else value.tz_convert(KST)


def session_open(value) -> pd.Timestamp:
    stamp = kst(value)
    return (stamp - pd.Timedelta(hours=9)).normalize() + pd.Timedelta(hours=9)


def refresh_slot(value) -> pd.Timestamp:
    """Pre-open reconstruction, then reconciliation after the daily close."""
    now = kst(value)
    day = now.normalize()
    slots = [day + pd.Timedelta(hours=8, minutes=20),
             day + pd.Timedelta(hours=9, minutes=5)]
    return max([day - pd.Timedelta(days=1) + pd.Timedelta(hours=9, minutes=5)]
               + [slot for slot in slots if slot <= now])


def next_refresh(value) -> pd.Timestamp:
    now = kst(value)
    day = now.normalize()
    return min(slot for slot in (
        day + pd.Timedelta(hours=8, minutes=20),
        day + pd.Timedelta(hours=9, minutes=5),
        day + pd.Timedelta(days=1, hours=8, minutes=20),
    ) if slot > now)


def normalize_bars(frame: pd.DataFrame) -> pd.DataFrame:
    bars = frame.loc[:, [c for c in ("open", "high", "low", "close", "volume", "value")
                         if c in frame]].copy()
    required = ["open", "high", "low", "close", "volume"]
    if not set(required).issubset(bars):
        raise ValueError("missing OHLCV columns")
    bars.index = pd.DatetimeIndex(bars.index)
    bars.index = (bars.index.tz_localize(KST) if bars.index.tz is None
                  else bars.index.tz_convert(KST))
    bars = bars.sort_index()
    bars = bars[~bars.index.duplicated(keep="last")].astype(float)
    if not np.isfinite(bars[required].to_numpy()).all():
        raise ValueError("nonfinite OHLCV")
    if ((bars[required[:4]] <= 0).any().any() or (bars.volume < 0).any()
            or (bars.high < bars[["open", "close", "low"]].max(axis=1)).any()
            or (bars.low > bars[["open", "close", "high"]].min(axis=1)).any()):
        raise ValueError("invalid OHLCV geometry")
    return bars


def snapshot_valid(payload: Mapping[str, Any] | None, now) -> bool:
    try:
        return (payload.get("version") == VERSION
                and kst(payload["as_of"]) <= kst(now) < kst(payload["valid_until"])
                and isinstance(payload["tickers"], dict))
    except (TypeError, ValueError, KeyError, AttributeError):
        return False


def load_snapshot(path: Path = CACHE_PATH) -> dict:
    try:
        payload = json.loads(path.read_text())
        return payload if isinstance(payload, dict) else {}
    except (OSError, ValueError):
        return {}


def save_snapshot(payload: dict, path: Path = CACHE_PATH) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(".tmp")
    temporary.write_text(json.dumps(payload, ensure_ascii=True, allow_nan=False))
    temporary.replace(path)
