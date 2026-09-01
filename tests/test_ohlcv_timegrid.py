from datetime import datetime
from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
from ohlcv_timegrid import normalize_ohlcv_time_grid
from upbit_api import UpbitAPI


def _sparse_frame() -> pd.DataFrame:
    return pd.DataFrame(
        {
            "open": [100.0, 102.0],
            "high": [101.0, 103.0],
            "low": [99.0, 101.0],
            "close": [100.0, 102.0],
            "volume": [10.0, 20.0],
            "value": [1_000.0, 2_040.0],
        },
        index=pd.to_datetime(["2026-09-01 03:00", "2026-09-01 03:15"]),
    )


def test_sparse_candles_advance_real_time_with_zero_flow() -> None:
    dense = normalize_ohlcv_time_grid(
        _sparse_frame(), minutes=5, end="2026-09-01 03:20"
    )

    assert list(dense.index) == list(pd.date_range("2026-09-01 03:00", periods=5, freq="5min"))
    assert dense.loc["2026-09-01 03:05", "close"] == 100.0
    assert dense.loc["2026-09-01 03:10", "open"] == 100.0
    assert dense.loc["2026-09-01 03:05", "volume"] == 0.0
    assert dense.loc["2026-09-01 03:10", "value"] == 0.0
    assert dense.loc["2026-09-01 03:20", "trade_value"] == 0.0
    assert bool(dense.loc["2026-09-01 03:15", "_actual_candle"])
    assert not bool(dense.loc["2026-09-01 03:20", "_actual_candle"])


def test_limit_counts_elapsed_intervals_not_trade_events() -> None:
    dense = normalize_ohlcv_time_grid(
        _sparse_frame(), minutes=5, end="2026-09-01 03:20", limit=3
    )

    assert list(dense.index) == list(pd.date_range("2026-09-01 03:10", periods=3, freq="5min"))
    assert dense["volume"].tolist() == [0.0, 20.0, 0.0]


def test_historical_end_never_keeps_future_cache_rows() -> None:
    frame = _sparse_frame()
    future = frame.copy()
    future.loc[pd.Timestamp("2026-09-01 04:00")] = [110.0, 111.0, 109.0, 110.0, 30.0, 3_300.0]

    dense = normalize_ohlcv_time_grid(
        future, minutes=5, end="2026-09-01 03:10", limit=3
    )

    assert dense.index.max() == pd.Timestamp("2026-09-01 03:10")
    assert dense["close"].tolist() == [100.0, 100.0, 100.0]
    assert dense["volume"].tolist() == [10.0, 0.0, 0.0]


def test_normalizing_an_existing_grid_preserves_synthetic_markers() -> None:
    first = normalize_ohlcv_time_grid(
        _sparse_frame(), minutes=5, end="2026-09-01 03:20"
    )
    second = normalize_ohlcv_time_grid(
        first, minutes=5, end="2026-09-01 03:20"
    )

    assert second["_actual_candle"].tolist() == [True, False, False, True, False]


def test_h4_keeps_upbit_exchange_phase() -> None:
    frame = pd.DataFrame(
        {
            "open": [100.0, 101.0],
            "high": [100.0, 101.0],
            "low": [100.0, 101.0],
            "close": [100.0, 101.0],
            "volume": [1.0, 1.0],
        },
        index=pd.to_datetime(["2026-08-31 21:00", "2026-09-01 05:00"]),
    )

    dense = normalize_ohlcv_time_grid(
        frame, minutes=240, end="2026-09-01 13:10"
    )

    assert list(dense.index) == list(
        pd.to_datetime(
            [
                "2026-08-31 21:00",
                "2026-09-01 01:00",
                "2026-09-01 05:00",
                "2026-09-01 09:00",
                "2026-09-01 13:00",
            ]
        )
    )
    assert dense.loc["2026-09-01 01:00", "volume"] == 0.0


def test_upbit_api_normalizes_minute_data_but_not_daily_data() -> None:
    api = UpbitAPI.__new__(UpbitAPI)
    api.logger = SimpleNamespace(error=lambda *_args, **_kwargs: None)
    api._rate_limit = lambda _name: None
    api._retry_call = lambda *_args, **_kwargs: _sparse_frame()

    with patch("upbit_api.datetime") as mocked_datetime:
        mocked_datetime.now.return_value = datetime(2026, 9, 1, 3, 20, 30)
        minute = api.get_ohlcv("KRW-TEST", interval="minute5", count=4)
    daily = api.get_ohlcv("KRW-TEST", interval="day", count=4)

    assert list(minute.index) == list(pd.date_range("2026-09-01 03:05", periods=4, freq="5min"))
    assert minute.loc["2026-09-01 03:10", "volume"] == 0.0
    assert len(daily) == 2


def test_upbit_api_interprets_historical_to_as_utc() -> None:
    api = UpbitAPI.__new__(UpbitAPI)
    api.logger = SimpleNamespace(error=lambda *_args, **_kwargs: None)
    api._rate_limit = lambda _name: None
    api._retry_call = lambda *_args, **_kwargs: _sparse_frame()

    result = api.get_ohlcv(
        "KRW-TEST",
        interval="minute5",
        count=4,
        to="2026-08-31 18:20:00",
    )

    assert result.index.max() == pd.Timestamp("2026-09-01 03:20")
