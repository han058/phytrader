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


def test_previous_subscription_generation_cannot_repopulate_cleared_cache():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-TEST"])
    old_generation = stream.snapshot()["generation"]
    stream.set_tickers(["KRW-TEST", "KRW-NEW"])
    stream.clear_history()

    stream._handle_message(
        _message("2026-08-21T09:00:20", 100.0, 1),
        generation=old_generation,
    )

    assert stream.get_history("KRW-TEST") is None


def test_subscription_growth_preserves_unchanged_ticker_history():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-TEST"])
    index = pd.date_range("2026-08-21 08:30:00", periods=30, freq="1min")
    seeded = pd.DataFrame(
        {
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 20.0,
            "value": 2_000.0,
        },
        index=index,
    )
    assert stream.seed_history("KRW-TEST", seeded) == 30

    assert stream.set_tickers(["KRW-TEST", "KRW-NEW"])

    history = stream.get_history("KRW-TEST")
    assert history is not None
    assert len(history) == 30
    assert stream.history_tickers(min_bars=30) == {"KRW-TEST"}
    assert stream.get_history("KRW-NEW") is None


def test_subscription_removal_drops_only_removed_ticker_history():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-KEEP", "KRW-REMOVE"])
    index = pd.date_range("2026-08-21 08:30:00", periods=30, freq="1min")
    seeded = pd.DataFrame(
        {
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 20.0,
            "value": 2_000.0,
        },
        index=index,
    )
    assert stream.seed_history("KRW-KEEP", seeded) == 30
    assert stream.seed_history("KRW-REMOVE", seeded) == 30

    assert stream.set_tickers(["KRW-KEEP", "KRW-NEW"])

    assert stream.get_history("KRW-KEEP") is not None
    assert stream.get_history("KRW-REMOVE") is None
    assert stream.history_tickers(min_bars=30) == {"KRW-KEEP"}


def test_one_minute_stream_merges_seed_and_live_candles_without_rest_replay():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        history_size=240,
    )
    stream.set_tickers(["KRW-TEST"])
    index = pd.date_range("2026-08-21 08:30:00", periods=30, freq="1min")
    seeded = pd.DataFrame(
        {
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 20.0,
            "value": 2_000.0,
        },
        index=index,
    )
    assert stream.seed_history("KRW-TEST", seeded) == 30

    stream._handle_message(_message("2026-08-21T09:00:00", 102.0, 3))
    history = stream.get_history("KRW-TEST", 200)

    assert history is not None
    assert len(history) == 31
    assert history.index[-1] == pd.Timestamp("2026-08-21 09:00:00")
    assert float(history.iloc[-1]["close"]) == 102.0
    assert stream.history_tickers(min_bars=30) == {"KRW-TEST"}


def test_one_minute_stream_uses_one_minute_bucket_boundaries():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(logger, minutes=1, log_prefix="EXPECTED_KRW")
    stream.set_tickers(["KRW-TEST"])

    stream._handle_message(_message("2026-08-21T09:00:20", 100.0, 1))
    stream._handle_message(_message("2026-08-21T09:01:01", 101.0, 2))
    frames, stats = stream.drain_completed()

    assert list(frames["KRW-TEST"].index) == [pd.Timestamp("2026-08-21 09:00:00")]
    assert stats["events"] == 1


def test_cache_only_stream_does_not_fill_completed_queue():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-TEST"])
    stream._handle_message(_message("2026-08-21T09:00:20", 100.0, 1))
    stream._handle_message(_message("2026-08-21T09:01:01", 101.0, 2))

    frames, stats = stream.drain_completed()
    assert frames == {}
    assert stats["events"] == 0


def test_clear_history_drops_rows_and_latest_after_delivery_gap():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-TEST"])
    stream._handle_message(_message("2026-08-21T09:00:20", 100.0, 1))

    assert stream.get_history("KRW-TEST") is not None
    assert stream.clear_history() == 1
    assert stream.get_history("KRW-TEST") is None
    assert stream.history_tickers(min_bars=1) == set()
    assert stream.snapshot()["last_message_at"] == 0.0


def test_warm_history_reports_empty_snapshot_for_retry():
    logger = SimpleNamespace(warning=lambda *_args, **_kwargs: None)
    stream = HealthyBreakoutCandleStream(
        logger,
        minutes=1,
        log_prefix="EXPECTED_KRW",
        emit_completed=False,
    )
    stream.set_tickers(["KRW-EMPTY", "KRW-READY"])
    index = pd.date_range("2026-08-21 08:30:00", periods=30, freq="1min")
    ready = pd.DataFrame(
        {
            "open": 100.0,
            "high": 101.0,
            "low": 99.0,
            "close": 100.0,
            "volume": 20.0,
            "value": 2_000.0,
        },
        index=index,
    )

    stats = stream.warm_history(
        ["KRW-EMPTY", "KRW-READY"],
        lambda ticker, _count: ready if ticker == "KRW-READY" else pd.DataFrame(),
        workers=2,
    )

    assert stats["ready_tickers"] == ["KRW-READY"]
    assert stats["failed_tickers"] == ["KRW-EMPTY"]
    assert stats["ready"] == 1
    assert stats["errors"] == 1
