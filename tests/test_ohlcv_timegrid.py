from __future__ import annotations

import pandas as pd

from ohlcv_timegrid import normalize_ohlcv_time_grid


def sparse_frame() -> pd.DataFrame:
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


def test_sparse_intervals_are_flat_and_have_zero_flow() -> None:
    dense = normalize_ohlcv_time_grid(
        sparse_frame(), minutes=5, end="2026-09-01 03:20"
    )

    assert list(dense.index) == list(
        pd.date_range("2026-09-01 03:00", periods=5, freq="5min")
    )
    assert dense.loc["2026-09-01 03:05", "close"] == 100.0
    assert dense.loc["2026-09-01 03:10", "open"] == 100.0
    assert dense.loc["2026-09-01 03:05", "volume"] == 0.0
    assert dense.loc["2026-09-01 03:10", "value"] == 0.0
    assert bool(dense.loc["2026-09-01 03:15", "_actual_candle"])
    assert not bool(dense.loc["2026-09-01 03:20", "_actual_candle"])


def test_limit_counts_elapsed_intervals() -> None:
    dense = normalize_ohlcv_time_grid(
        sparse_frame(), minutes=5, end="2026-09-01 03:20", limit=3
    )

    assert list(dense.index) == list(
        pd.date_range("2026-09-01 03:10", periods=3, freq="5min")
    )
    assert dense["volume"].tolist() == [0.0, 20.0, 0.0]


def test_historical_end_excludes_future_rows() -> None:
    frame = sparse_frame()
    frame.loc[pd.Timestamp("2026-09-01 04:00")] = [
        110.0, 111.0, 109.0, 110.0, 30.0, 3_300.0
    ]

    dense = normalize_ohlcv_time_grid(
        frame, minutes=5, end="2026-09-01 03:10", limit=3
    )

    assert dense.index.max() == pd.Timestamp("2026-09-01 03:10")
    assert dense["close"].tolist() == [100.0, 100.0, 100.0]
    assert dense["volume"].tolist() == [10.0, 0.0, 0.0]


def test_existing_synthetic_markers_are_preserved() -> None:
    first = normalize_ohlcv_time_grid(
        sparse_frame(), minutes=5, end="2026-09-01 03:20"
    )
    second = normalize_ohlcv_time_grid(
        first, minutes=5, end="2026-09-01 03:20"
    )

    assert second["_actual_candle"].tolist() == [True, False, False, True, False]


def test_four_hour_grid_preserves_exchange_phase() -> None:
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
