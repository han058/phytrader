"""Refresh forming-signal context from native M5, independently of batch scans."""

from __future__ import annotations

from typing import Any, Mapping

import pandas as pd

from ohlcv_timegrid import normalize_ohlcv_time_grid


MAX_STREAM_IDLE_SEC = 30.0


def _kst(value: Any) -> pd.Timestamp:
    stamp = pd.Timestamp(value)
    return (
        stamp.tz_convert("Asia/Seoul").tz_localize(None)
        if stamp.tzinfo is not None else stamp
    )


def context_delivery_changed(before: Mapping[str, Any], after: Mapping[str, Any]) -> bool:
    return not after.get("connected") or any(
        before.get(key) != after.get(key)
        for key in ("generation", "reconnects", "connected_since")
    )


def build_forming_m5_context(
    base_map: Mapping[str, pd.DataFrame], stream: Any, *, now: Any, completed_only: bool = False,
) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
    """Overlay native M5 only; never turn M1 into price/volume candles.

    A missing candle means zero trading only when its entire interval was
    observed on the current connection. A disconnect is not a quiet market.
    Caller-owned batch frames remain untouched for every other strategy.
    """
    clock = _kst(now)
    required = (clock.floor("min") - pd.Timedelta(minutes=1)).floor("5min")
    required -= pd.Timedelta(minutes=5)
    if completed_only:
        required = clock.floor("5min")-pd.Timedelta(minutes=5)
    updates, transport = stream.completed_history_snapshot(clock, tickers=base_map.keys())
    wall_time = clock.tz_localize("Asia/Seoul").timestamp()
    usable = bool(
        transport.get("connected")
        and transport.get("connected_since", 0) > 0
        and transport.get("last_message_at", 0) > 0
        and wall_time - float(transport["last_message_at"]) <= MAX_STREAM_IDLE_SEC
    )
    since = (
        pd.Timestamp(transport["connected_since"], unit="s", tz="UTC")
        .tz_convert("Asia/Seoul").tz_localize(None)
        if usable else None
    )
    stats = {
        "required": required.isoformat(), "ready": 0, "stale": 0,
        "ws_updated": 0, "zero_intervals": 0, "stale_tickers": [],
        "stream_usable": int(usable), "transport": transport,
    }
    result = {}
    for ticker, raw in base_map.items():
        if raw is None or raw.empty:
            result[ticker] = raw
            stats["stale"] += 1
            stats["stale_tickers"].append(ticker)
            continue
        base = raw.copy()
        index = pd.to_datetime(base.index)
        if index.tz is not None:
            index = index.tz_convert("Asia/Seoul").tz_localize(None)
        base.index = index
        base = base.loc[base.index <= required].sort_index()
        base = base.loc[~base.index.duplicated(keep="last")]
        if "_actual_candle" not in base:
            base["_actual_candle"] = True
        merged = base
        native = updates.get(ticker) if usable else None
        if not base.empty and usable:
            native = native.loc[native.index <= required].copy() if native is not None else None
            if native is not None:
                # A completed REST candle is authoritative. Only append newer
                # bars or replace synthetic zero-trade placeholders.
                actual_rest = base.index[base["_actual_candle"].eq(True)]
                native = native.loc[~native.index.isin(actual_rest)]
            missing = pd.date_range(
                base.index[-1] + pd.Timedelta(minutes=5), required, freq="5min",
            )
            observed = native.index if native is not None else pd.DatetimeIndex([])
            retained_from = transport.get("retained_from", {}).get(ticker)
            coverage_start = max(since, retained_from) if retained_from is not None else since
            unobserved = [
                stamp for stamp in missing
                if stamp not in observed and stamp < coverage_start
            ]
            if not unobserved:
                pieces = [base]
                if native is not None and not native.empty:
                    native["_actual_candle"] = True
                    if "trade_value" in base:
                        native["trade_value"] = native["value"]
                    pieces.append(native)
                if len(missing) or len(pieces) > 1:
                    merged = pd.concat(pieces)
                    merged = merged.loc[~merged.index.duplicated(keep="last")].sort_index()
                    merged = normalize_ohlcv_time_grid(
                        merged, minutes=5, end=required, limit=max(len(raw), 320),
                    )
                    stats["ws_updated"] += 1
                stats["zero_intervals"] += sum(stamp not in observed for stamp in missing)
        ready = not merged.empty and merged.index[-1] == required
        stats["ready" if ready else "stale"] += 1
        if not ready:
            stats["stale_tickers"].append(ticker)
        result[ticker] = merged
    return result, stats
