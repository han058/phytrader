from types import SimpleNamespace

import pandas as pd
import pytest

from auto_runner import demo_candles, main
from backtest import run_backtest
from base_swing_book import SwingBook, book_fill
from signal_verifier import SignalVerifier
from socket_bot import TradeStrengthWindow
from strategy import TradingStrategy
from trading_bot import TradingBot


def replay(frame, **kwargs):
    return run_backtest(frame, ticker="KRW-DEMO", strategy=TradingStrategy(3),
                        fee_rate=0.001, slippage=0.002, **kwargs)


def test_demo_is_offline_and_reports_open_position(monkeypatch, capsys):
    def unexpected_io(*args, **kwargs):
        pytest.fail("unexpected HTTP request")

    monkeypatch.setattr("requests.sessions.Session.request", unexpected_io)
    main()
    output = capsys.readouterr().out
    assert "OFFLINE" in output
    assert "Open positions excluded from results: 1" in output


def test_next_actual_open_and_round_trip_costs():
    bars = demo_candles()
    trades, stats, position = replay(bars)
    assert stats["wins"] == stats["losses"] == 1
    assert stats["total_trades"] == 2
    first = trades[0]
    assert first["entry_time"] == pd.Timestamp("2024-01-02 09:25")
    assert first["exit_time"] == pd.Timestamp("2024-01-02 09:40")
    assert first["hold_candles"] == 3
    expected = 104 * 0.998 * 0.999 / (101 * 1.002 * 1.001) - 1
    assert first["profit_pct"] == pytest.approx(expected * 100)
    assert position.entry_time == bars.index[-1]


def test_future_data_and_exit_candle_low_do_not_change_completed_trade():
    bars = demo_candles()
    original = replay(bars)[0][0]
    bars.loc[original["exit_time"]:, "low"] = 1.0
    bars.loc[bars.index[-1], ["open", "high", "close"]] = 200.0
    assert replay(bars)[0][0] == original
    assert replay(bars.loc[:original["exit_time"]])[0] == [original]


@pytest.mark.parametrize("at", ["09:15", "09:25"])
def test_warning_blocks_signal_and_fill_but_not_exit(at):
    bars = demo_candles()
    bars["caution"] = True
    bars.loc["2024-01-02 09:40", "warning"] = True
    assert replay(bars)[0][0]["entry_time"] == bars.index[4]
    bars.loc["2024-01-02 " + at, "warning"] = True
    assert replay(bars)[0][0]["entry_time"] > bars.index[4]
    assert replay(bars.drop(columns="warning"))[0] == []


def test_signal_at_end_never_fills_and_rejects_bad_prices():
    bars = demo_candles().iloc[:4]
    assert replay(bars) == ([], {"total_trades": 0}, None)
    bars.loc[bars.index[-1], "open"] = float("nan")
    with pytest.raises(ValueError, match="price"):
        replay(bars)


def test_paper_ledger_resumes_pending_intent_rejects_duplicate_and_settles_partial(tmp_path):
    path = tmp_path / "paper.sqlite"
    book = SwingBook(path)
    now = pd.Timestamp("2024-01-02 09:25", tz="Asia/Seoul")
    key = "demo"
    oid = book.claim(key, "KRW-DEMO", 2, now)
    assert oid and book.claim(key, "KRW-DEMO", 2, now) is None
    book = SwingBook(path)
    assert book.rows()[0]["pending"] == oid
    assert book.settle(key, oid, 2, 200, 0.2, now)
    assert not book.settle(key, oid, 2, 200, 0.2, now)
    row = book.rows()[0]
    sell = book.sell_intent(row, "exit", 2, now)
    assert sell and not book.sell_intent(row, "exit", 2, now)
    with pytest.raises(ValueError):
        book.settle(key, sell, 3, 330, 0.33, now)
    assert book.settle(key, sell, 1, 110, 0.11, now)
    assert book.rows()[0]["qty"] == 1
    assert not book.sell_intent(row, "exit", 1, now)
    final = book.sell_intent(book.rows()[0], "exit", 1, now)
    assert book.settle(key, final, 1, 98, 0.098, now)
    assert book.rows() == []
    with book.db() as c:
        fills = c.execute("SELECT action, pnl FROM fills ORDER BY rowid").fetchall()
        assert [f["action"] for f in fills] == ["BUY", "PARTIAL_SELL", "SELL"]
        assert sum(f["pnl"] for f in fills) == pytest.approx(8 - 0.2 - 0.11 - 0.098)


def test_depth_must_cover_full_order():
    book = {"orderbook_units": [
        {"ask_price": 100, "ask_size": 2}, {"ask_price": 101, "ask_size": 1},
    ]}
    assert book_fill(book, 3, "ask") == pytest.approx(301 / 3)
    assert book_fill(book, 4, "ask") is None


def test_trade_flow_uses_notional_and_expires_old_prints():
    window = TradeStrengthWindow(5)
    window.add(1, 10, 2, "BID")
    window.add(3, 5, 2, "ASK")
    assert window.strength(5) == (200, 30)
    assert window.strength(7) == (0, 10)


def test_reconciler_does_not_accept_a_live_adapter(tmp_path):
    with pytest.raises(ValueError, match="paper-only"):
        TradingBot("KRW-DEMO", SimpleNamespace(), trade_log_path=tmp_path / "paper.log")


def test_page_overlap_uses_newest_observation():
    bars = demo_candles()
    correction = bars.tail(1).assign(close=120.0)
    merged = SignalVerifier()._merge_ohlcv_chunks([bars, None, correction])
    assert len(merged) == len(bars)
    assert merged.iloc[-1]["close"] == 120.0
