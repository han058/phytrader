from types import SimpleNamespace
from unittest.mock import patch

import pandas as pd
import pytest

from forming_m5_context import build_forming_m5_context, context_delivery_changed
from healthy_breakout_candle_stream import HealthyBreakoutCandleStream

NOW = pd.Timestamp("2026-09-08 22:21:10")
BUCKET = NOW.floor("5min")


def _epoch(stamp):
    return pd.Timestamp(stamp).tz_localize("Asia/Seoul").timestamp()


def _frame(end, count=320):
    return pd.DataFrame(
        {"open": 85., "high": 88., "low": 84., "close": 85.,
         "volume": 100_000., "value": 8_500_000.},
        index=pd.date_range(end=end, periods=count, freq="5min"),
    )


def _message(ticker, stamp, *, close=90., volume=500_000.):
    return {
        "code": ticker, "candle_date_time_kst": str(stamp),
        "opening_price": 85.1, "high_price": max(91.3, close),
        "low_price": 84.5, "trade_price": close,
        "candle_acc_trade_volume": volume,
        "candle_acc_trade_price": volume * close,
    }


def _stream(*tickers, since="2026-09-08 22:09:00"):
    stream = HealthyBreakoutCandleStream(
        SimpleNamespace(warning=lambda *a: None), minutes=5,
        history_size=30, emit_completed=False, reset_on_disconnect=True,
    )
    stream.set_tickers(tickers)
    stream._connected = True
    stream._connected_since = _epoch(since)
    stream._last_message_at = _epoch(NOW)
    return stream


def _push(stream, ticker="KRW-SAMPLE", stamp="2026-09-08 22:15:00", **kwargs):
    with patch("healthy_breakout_candle_stream.time.time", return_value=_epoch(NOW)):
        stream._handle_message(_message(ticker, stamp, **kwargs))


def test_scoped_native_snapshot_preserves_requested_candles_and_delivery_epoch():
    stream = _stream("KRW-A", "KRW-B")
    _push(stream, "KRW-A")
    _push(stream, "KRW-B")
    full, full_transport = stream.completed_history_snapshot(NOW)
    scoped, scoped_transport = stream.completed_history_snapshot(NOW, tickers=["KRW-A"])
    assert set(full) == {"KRW-A", "KRW-B"} and set(scoped) == {"KRW-A"}
    pd.testing.assert_frame_equal(full["KRW-A"], scoped["KRW-A"])
    for key in ("connected", "connected_since", "generation", "reconnects", "last_message_at"):
        assert full_transport[key] == scoped_transport[key]
    assert stream.completed_history_snapshot(NOW, tickers=[])[0] == {}


def test_context_only_materializes_requested_native_tickers():
    stream = _stream("KRW-A", "KRW-B")
    _push(stream, "KRW-A")
    _push(stream, "KRW-B")
    with patch.object(stream, "completed_history_snapshot", wraps=stream.completed_history_snapshot) as snapshot:
        result, _ = build_forming_m5_context({"KRW-A": _frame("2026-09-08 22:10")}, stream, now=NOW)
    assert set(snapshot.call_args.kwargs["tickers"]) == {"KRW-A"}
    assert set(result) == {"KRW-A"}


def test_completed_research_context_includes_latest_close_not_forming_bar():
    stream = _stream("KRW-SAMPLE")
    _push(stream, stamp="2026-09-08 22:15:00")
    _push(stream, stamp="2026-09-08 22:20:00", close=999.)
    context, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 22:10")}, stream,
        now=pd.Timestamp("2026-09-08 22:20:02"), completed_only=True)
    assert stats["ready"] == 1
    assert context["KRW-SAMPLE"].index[-1] == pd.Timestamp("2026-09-08 22:15")
    assert context["KRW-SAMPLE"].close.iloc[-1] != 999.


def test_whole_observed_quiet_interval_is_zero_not_repeated_volume():
    stream = _stream("KRW-QUIET")
    result, stats = build_forming_m5_context(
        {"KRW-QUIET": _frame("2026-09-08 22:10")}, stream, now=NOW,
    )
    last = result["KRW-QUIET"].iloc[-1]
    assert stats["zero_intervals"] == stats["ready"] == 1
    assert last["volume"] == last["value"] == 0
    assert last["open"] == last["high"] == last["low"] == last["close"] == 85
    assert not last["_actual_candle"]


@pytest.mark.parametrize("since", ["2026-09-08 22:16", "2026-09-08 22:20"])
def test_unobserved_gap_is_not_fabricated_as_zero(since):
    stream = _stream("KRW-SAMPLE", since=since)
    result, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 22:10")}, stream, now=NOW,
    )
    assert stats["ready"] == 0 and stats["stale"] == 1
    assert stats["zero_intervals"] == 0
    assert result["KRW-SAMPLE"].index[-1] == pd.Timestamp("2026-09-08 22:10")


def test_native_snapshot_can_repair_preconnection_gap_without_m1_aggregation():
    stream = _stream("KRW-SAMPLE", since="2026-09-08 22:20")
    _push(stream)
    result, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 22:10")}, stream, now=NOW,
    )
    assert stats["ready"] == 1
    assert result["KRW-SAMPLE"].iloc[-1]["volume"] == 500_000


def test_disconnect_clears_only_opted_in_context_stream():
    stream = _stream("KRW-SAMPLE")
    _push(stream)
    before = stream.snapshot()
    stream._mark_disconnected()
    assert stream.get_history("KRW-SAMPLE") is None
    assert context_delivery_changed(before, stream.snapshot())
    result, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 22:10")}, stream, now=NOW,
    )
    assert stats["stream_usable"] == 0 and stats["stale"] == 1
    legacy = HealthyBreakoutCandleStream(SimpleNamespace(warning=lambda *a: None))
    legacy.set_tickers(["KRW-SAMPLE"])
    _push(legacy)
    legacy._mark_disconnected()
    assert legacy.get_history("KRW-SAMPLE") is not None


def test_idle_stream_does_not_invent_missing_candles():
    stream = _stream("KRW-SAMPLE")
    stream._last_message_at = _epoch(NOW) - 31
    _, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 22:10")}, stream, now=NOW,
    )
    assert stats["stream_usable"] == stats["zero_intervals"] == 0
    assert stats["stale"] == 1


def test_subscription_change_is_unobserved_until_reconnected():
    stream = _stream("KRW-SAMPLE")
    _push(stream)
    old_generation = stream.snapshot()["generation"]
    stream.set_tickers(["KRW-SAMPLE", "KRW-NEW"])
    stream._handle_message(
        _message("KRW-SAMPLE", "2026-09-08 22:15"), generation=old_generation,
    )
    assert not stream.snapshot()["connected"]
    assert stream.get_history("KRW-SAMPLE") is None
    _, stats = build_forming_m5_context(
        {ticker: _frame("2026-09-08 22:10") for ticker in ["KRW-SAMPLE", "KRW-NEW"]},
        stream, now=NOW,
    )
    assert stats["stale"] == 2
    assert stats["stream_usable"] == stats["zero_intervals"] == 0


def test_evicted_native_history_is_not_fabricated_as_quiet_trading():
    stream = _stream("KRW-SAMPLE", since="2026-09-08 18:00")
    for stamp in pd.date_range(end="2026-09-08 22:15", periods=35, freq="5min"):
        _push(stream, stamp=stamp)
    _, stats = build_forming_m5_context(
        {"KRW-SAMPLE": _frame("2026-09-08 18:55")}, stream, now=NOW,
    )
    assert len(stream.get_history("KRW-SAMPLE", 200)) == 30
    assert stats["stale"] == 1
    assert stats["zero_intervals"] == 0


def test_fresh_rest_still_works_when_context_stream_is_disconnected():
    stream = _stream("KRW-SAMPLE")
    stream._mark_disconnected()
    base = {"KRW-SAMPLE": _frame("2026-09-08 22:15")}
    result, stats = build_forming_m5_context(base, stream, now=NOW)
    assert stats["ready"] == 1 and stats["stale"] == 0


def test_synthetic_rest_placeholder_can_be_repaired_by_native_candle():
    base = _frame("2026-09-08 22:15")
    base["_actual_candle"] = True
    base.loc[base.index[-1], ["volume", "value", "_actual_candle"]] = [0, 0, False]
    stream = _stream("KRW-SAMPLE")
    _push(stream)
    result, stats = build_forming_m5_context({"KRW-SAMPLE": base}, stream, now=NOW)
    assert stats["ws_updated"] == 1
    assert result["KRW-SAMPLE"].iloc[-1]["volume"] == 500_000
    assert result["KRW-SAMPLE"].iloc[-1]["_actual_candle"]


def test_midnight_and_minute_boundary_cutoffs_stay_causal():
    for now, expected in [
        ("2026-09-09 00:00:10", "2026-09-08 23:50"),
        ("2026-09-09 00:01:10", "2026-09-08 23:55"),
        ("2026-09-09 09:00:10+09:00", "2026-09-09 08:50"),
    ]:
        stream = _stream("KRW-SAMPLE")
        stream._mark_disconnected()
        result, stats = build_forming_m5_context(
            {"KRW-SAMPLE": _frame(expected)}, stream, now=now,
        )
        assert stats["required"] == pd.Timestamp(expected).isoformat()
        assert result["KRW-SAMPLE"].index[-1] == pd.Timestamp(expected)


@pytest.mark.parametrize("field,value", [
    ("generation", 2), ("reconnects", 1), ("connected_since", 20.), ("connected", False),
])
def test_midscan_context_delivery_change_invalidates_snapshot(field, value):
    before = {"connected": True, "generation": 1, "reconnects": 0, "connected_since": 10.}
    assert not context_delivery_changed(before, dict(before))
    assert context_delivery_changed(before, {**before, field: value})
