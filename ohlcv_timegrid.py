#!/usr/bin/env python3
"""Normalize Upbit OHLCV onto a real elapsed-time grid.

Upbit omits intervals without trades.  Indicators must still advance through
those intervals: price stays at the last traded close while volume and traded
value are zero.  Otherwise a row-based 60-minute return can silently span
several hours on an inactive ticker.
"""

from __future__ import annotations

from typing import Any, Optional

import numpy as np
import pandas as pd


PRICE_COLUMNS = ("open", "high", "low", "close")
FLOW_COLUMNS = ("volume", "value", "trade_value")


def _kst_naive(value: Any) -> pd.Timestamp:
    stamp = pd.Timestamp(value)
    if stamp.tzinfo is not None:
        stamp = stamp.tz_convert("Asia/Seoul").tz_localize(None)
    return stamp


def interval_minutes(interval: str) -> Optional[int]:
    text = str(interval or "").strip().lower()
    if text.startswith("minute"):
        try:
            minutes = int(text.removeprefix("minute"))
            return minutes if minutes > 0 else None
        except ValueError:
            return None
    return None


def normalize_ohlcv_time_grid(
    frame: Optional[pd.DataFrame],
    *,
    minutes: int,
    end: Any = None,
    limit: Optional[int] = None,
) -> Optional[pd.DataFrame]:
    """Return OHLCV on a dense KST-naive time grid.

    Missing intervals are synthetic flat candles.  Their OHLC equals the last
    traded close and their volume/value is zero.  ``_actual_candle`` records
    whether Upbit supplied the interval, so callers can audit market activity
    without confusing a synthetic flat bar with an exchange candle.
    """
    if frame is None:
        return None
    if len(frame) == 0:
        return frame.copy()
    step = int(minutes)
    if step <= 0:
        raise ValueError("minutes must be positive")

    out = frame.copy()
    index = pd.to_datetime(out.index, errors="coerce")
    if getattr(index, "tz", None) is not None:
        index = index.tz_convert("Asia/Seoul").tz_localize(None)
    out.index = index
    out = out.loc[~out.index.isna()]
    out = out.loc[~out.index.duplicated(keep="last")].sort_index()
    if out.empty:
        return out

    requested_end = out.index[-1] if end is None else _kst_naive(end)
    out = out.loc[out.index <= requested_end]
    if out.empty:
        return out

    frequency = f"{step}min"
    for column in set(PRICE_COLUMNS + FLOW_COLUMNS).intersection(out.columns):
        out[column] = pd.to_numeric(out[column], errors="coerce")

    # Preserve the exchange's candle phase.  Native Upbit H4 starts at
    # 01/05/09/... KST, so flooring to wall-clock 00/04/08 would shift every
    # candle even though M1/M5 happen to align with midnight.
    anchor = out.index[0]
    elapsed_steps = max(0, int((requested_end - anchor) // pd.Timedelta(minutes=step)))
    grid_end = anchor + pd.Timedelta(minutes=step * elapsed_steps)
    grid = pd.date_range(anchor, grid_end, freq=frequency)
    if "_actual_candle" in out:
        actual_source = out["_actual_candle"].fillna(False).astype(bool)
    else:
        actual_source = pd.Series(True, index=out.index, dtype=bool)
    actual = actual_source.reindex(grid, fill_value=False)
    dense = out.reindex(grid)
    dense["_actual_candle"] = actual.astype(bool)

    if "close" not in dense.columns:
        return dense.iloc[-int(limit):] if limit else dense
    close = pd.to_numeric(dense["close"], errors="coerce").ffill()
    for column in PRICE_COLUMNS:
        if column not in dense.columns:
            dense[column] = close
        else:
            dense[column] = pd.to_numeric(dense[column], errors="coerce").fillna(close)
    for column in FLOW_COLUMNS:
        if column in dense.columns:
            dense[column] = pd.to_numeric(dense[column], errors="coerce").fillna(0.0)

    # Ensure both common value aliases preserve the zero-trade meaning.
    if "value" not in dense.columns and "trade_value" in dense.columns:
        dense["value"] = dense["trade_value"]
    if "trade_value" not in dense.columns and "value" in dense.columns:
        dense["trade_value"] = dense["value"]
    if "value" not in dense.columns and "volume" in dense.columns:
        dense["value"] = dense["close"] * dense["volume"]
        dense["trade_value"] = dense["value"]
    for column in ("volume", "value", "trade_value"):
        if column in dense.columns:
            dense[column] = dense[column].replace([np.inf, -np.inf], np.nan).fillna(0.0)

    dense.index.name = frame.index.name
    if limit is not None:
        requested = max(0, int(limit))
        dense = dense.iloc[-requested:] if requested else dense.iloc[0:0]
    return dense
