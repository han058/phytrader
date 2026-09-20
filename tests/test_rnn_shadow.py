from types import SimpleNamespace
from unittest.mock import Mock
import numpy as np
import pandas as pd
import pytest

from rnn_shadow_model import epoch, feature_frame, from_epoch, sequence
from rnn_shadow import full_bid_vwap, label_outcomes

AT = pd.Timestamp("2026-09-20 10:00:00")
NOW = epoch(AT)+5


def bars(end=AT, periods=100):
    index = pd.date_range(end=end-pd.Timedelta(minutes=5), periods=periods, freq="5min")
    close = 100+np.arange(periods)*.01
    return pd.DataFrame(dict(open=close-.01, high=close+.03, low=close-.04,
                             close=close, volume=100., value=close*100), index=index)


def reader():
    book = dict(timestamp=int(NOW*1000), orderbook_units=[dict(bid_price=100.9, bid_size=20)])
    return SimpleNamespace(candles=Mock(side_effect=lambda ticker, end: bars(end)),
                           book=Mock(return_value=book))


def test_feature_parity_and_forming_candle_cannot_change_sequence():
    raw, btc = bars(), bars()
    baseline, ref = sequence(raw, btc, AT)
    direct = feature_frame(raw, btc).tail(36).to_numpy(np.float32)
    np.testing.assert_allclose(baseline, direct, rtol=1e-5, atol=1e-5)
    future = pd.DataFrame({col: [float("nan")] for col in raw.columns}, index=[AT])
    contaminated = pd.concat([raw, future])
    actual, actual_ref = sequence(contaminated, pd.concat([btc, future]), AT)
    np.testing.assert_array_equal(baseline, actual)
    assert actual_ref == ref


@pytest.mark.parametrize("which", ["ticker", "btc"])
def test_history_gap_is_not_filled_with_synthetic_prices(which):
    raw, btc = bars(), bars()
    if which == "ticker":
        raw = raw.drop(raw.index[-40])
    else:
        btc = btc.drop(btc.index[-40])
    with pytest.raises(ValueError, match="history_gap"):
        sequence(raw, btc, AT)


def test_timezone_is_independent_of_server_timezone():
    utc = AT.tz_localize("Asia/Seoul").tz_convert("UTC")
    assert epoch(AT) == epoch(utc)
    assert from_epoch(epoch(utc)) == AT


@pytest.mark.parametrize("case", ["old", "future", "depth", "negative", "nan"])
def test_bid_quote_must_be_fresh_full_size_and_valid(case):
    book = reader().book()
    if case == "old": book["timestamp"] -= 4000
    if case == "future": book["timestamp"] += 1000
    if case == "depth": book["orderbook_units"][0]["bid_size"] = .1
    if case == "negative": book["orderbook_units"][0]["bid_price"] = -100
    if case == "nan": book["orderbook_units"][0]["bid_price"] = float("nan")
    assert full_bid_vwap(book, 2, NOW) is None


def test_bid_vwap_respects_quantity():
    book = dict(timestamp=NOW*1000, orderbook_units=[dict(bid_price=101, bid_size=1),
                                                     dict(bid_price=100, bid_size=2)])
    assert full_bid_vwap(book, 2, NOW) == 100.5


def test_labels_mature_by_horizon_and_missing_future_bars_are_censored(tmp_path):
    payload = dict(bar_end=epoch(AT), reference_price=100., position=dict(entry_price=100., fee_rate=.0005))
    raw = bars(AT+pd.Timedelta(hours=1))
    outcomes, due = label_outcomes(payload, raw, NOW+900)
    assert set(outcomes) == {"15"} and due == epoch(AT)+1805
    outcomes, due = label_outcomes(payload, raw.drop(AT+pd.Timedelta(minutes=20)), NOW+3600, outcomes)
    assert outcomes["15"]["status"] == "observed"
    assert outcomes["30"]["status"] == "censored"
    assert outcomes["60"]["status"] == "censored" and due is None
