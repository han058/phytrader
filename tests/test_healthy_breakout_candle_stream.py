from types import SimpleNamespace

import pandas as pd

from healthy_breakout_candle_stream import HealthyBreakoutCandleStream


def _message(candle_time: str, close: float, timestamp_ms: int) -> dict:
    return {
        "code": "KRW-TEST",
        "candle_date_time_kst": candle_time,
        "opening_price": 100.0,
        "high_price": max(101.0, close),
        "low_price": 99.0,
        "trade_price": close,
        "candle_acc_trade_volume": 20.0,
        "candle_acc_trade_price": close * 20.0,
        "timestamp": timestamp_ms,
    }


def test_stream_emits_latest_version_only_when_m5_bucket_advances():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(logger)
    stream.set_tickers(["KRW-TEST"])

    stream._handle_message(_message("2026-08-21T09:00:00", 100.0, 1))
    stream._handle_message(_message("2026-08-21T09:00:00", 101.0, 2))
    frames, stats = stream.drain_completed()
    assert frames == {}
    assert stats["events"] == 0

    stream._handle_message(_message("2026-08-21T09:05:00", 102.0, 3))
    frames, stats = stream.drain_completed()
    completed = frames["KRW-TEST"]
    assert list(completed.index) == [pd.Timestamp("2026-08-21 09:00:00")]
    assert float(completed.iloc[-1]["close"]) == 101.0
    assert stats["events"] == 1


def test_removed_subscription_cannot_emit_stale_event():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(logger)
    stream.set_tickers(["KRW-TEST"])
    stream._handle_message(_message("2026-08-21T09:00:00", 100.0, 1))
    stream.set_tickers([])
    stream._handle_message(_message("2026-08-21T09:05:00", 102.0, 2))
    frames, _ = stream.drain_completed()
    assert frames == {}
