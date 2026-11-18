from concurrent.futures import ThreadPoolExecutor, Future
from datetime import datetime
from threading import Event
import json
import time
from types import SimpleNamespace
from unittest.mock import Mock, patch

import pandas as pd
import pytest
import trading_bot
from trading_bot import TradingBot
from anchor_release_strategy import AttemptLedger
from daily_anchor_attention import kst, refresh_slot, snapshot_valid, session_open
from daily_anchor_attention_scan import DailyAnchorAttentionRefresh
from entry_scan_scheduler import BackgroundEntryScanner


def test_native_scan_completes_without_blocking_the_live_loop():
    release, entered = Event(), Event()
    def scan(**kwargs):
        entered.set()
        assert release.wait(5)
        return ["candidate"], [{"event_time": kwargs["now"]}], {"accepted": 1}
    with ThreadPoolExecutor(max_workers=1) as executor:
        worker = BackgroundEntryScanner(SimpleNamespace(scan=scan), executor)
        now = datetime(2026, 11, 17, 10, 1, 2)
        assert worker.scan(now=now)[2]["background_pending"]
        assert entered.wait(2)
        assert worker.take_ready() is None
        for _ in range(20):
            assert worker.scan(now=now)[0] == []
        release.set()
        worker.future.result(timeout=5)
        result = worker.scan(now=now)
        assert result[0] == ["candidate"] and result[1][0]["event_time"] == now
        assert worker.future is None  # no same-minute no-op busy loop
        assert worker.scan(now=now)[0] == []  # delivered once


def test_completed_live_candidate_survives_next_submission_failure():
    executor = Mock()
    worker = BackgroundEntryScanner(Mock(), executor)
    worker.started = time.monotonic()
    worker.future = Future()
    worker.future.set_result((["candidate"], [dict(accepted=True)], {}))
    executor.submit.side_effect = RuntimeError("executor unavailable")
    result = worker.scan(now=datetime(2026,11,17,10,2))
    assert result[0] == ["candidate"]
    assert "RuntimeError" in result[2]["next_submit_error"]


def order_bot(scanner):
    bot = TradingBot.__new__(TradingBot)
    bot.entry_type, bot.ticker = "example", "KRW-X"
    bot.logger, bot.api = Mock(), Mock()
    bot._production_buy_preflight = Mock(return_value=True)
    bot._find_recent_matching_order = Mock(return_value=None)
    bot.buy_attempt_guard = scanner.order_permit(dict(campaign_id="session:KRW-X:area", event_time="2026-11-17T10:00:00"))
    bot.api.buy_market_order.return_value = {"uuid": "market-1"}
    bot.api.buy_limit_order.return_value = {"uuid": "limit-1"}
    return bot


@pytest.mark.parametrize("kind", ["market", "limit"])
def test_preflight_rejection_does_not_consume_campaign_then_real_submit_does(tmp_path, kind):
    scanner = AttemptLedger(tmp_path/"ledger.json")
    bot = order_bot(scanner)
    submit = (lambda: bot._submit_market_buy_once(10000)) if kind=="market" else (lambda: bot._submit_limit_buy_once(100,100))
    bot._production_buy_preflight.return_value = False
    assert submit() is None and scanner.attempts == {}
    assert not (tmp_path/"ledger.json").exists()
    bot._production_buy_preflight.return_value = True
    assert submit()["uuid"] == kind+"-1"
    entry = scanner.attempts["session:KRW-X:area"]
    assert entry["status"] == "order_acknowledged" and entry["order_uuid"] == kind+"-1"
    assert submit() is None
    assert getattr(bot.api,"buy_"+kind+"_order").call_count == 1


@pytest.mark.parametrize("failure", ["timeout", "empty_response"])
def test_unknown_order_stays_blocked_across_restart(tmp_path, monkeypatch, failure):
    path = tmp_path/"ledger.json"
    bot = order_bot(AttemptLedger(path))
    monkeypatch.setattr(trading_bot.time, "sleep", lambda _: None)
    if failure=="timeout":
        bot.api.buy_market_order.side_effect = TimeoutError("response lost")
        with pytest.raises(TimeoutError):
            bot._submit_market_buy_once(10000)
    else:
        bot.api.buy_market_order.return_value = None
        assert bot._submit_market_buy_once(10000) is None
    restarted = order_bot(AttemptLedger(path))
    assert restarted._submit_market_buy_once(10000) is None
    restarted.api.buy_market_order.assert_not_called()
    assert json.loads(path.read_text())["session:KRW-X:area"]["status"] == "submission_started"


def test_two_scanner_instances_cannot_submit_the_same_campaign(tmp_path):
    path = tmp_path/"ledger.json"
    scanners = [AttemptLedger(path) for _ in range(20)]
    with ThreadPoolExecutor(max_workers=8) as executor:
        allowed = list(executor.map(lambda s: s.begin_submission("same", "2026-11-17T10:00"), scanners))
    assert sum(allowed) == 1
    assert list(json.loads(path.read_text())) == ["same"]


def test_ledger_write_failure_prevents_api_and_legacy_record_remains_blocked(tmp_path):
    path = tmp_path/"ledger.json"
    scanner = AttemptLedger(path)
    bot = order_bot(scanner)
    with patch("anchor_release_strategy.os.fsync", side_effect=OSError("disk full")):
        with pytest.raises(OSError):
            bot._submit_market_buy_once(10000)
    bot.api.buy_market_order.assert_not_called()
    path.write_text(json.dumps({"session:KRW-X:area": "2026-11-17T10:00:00+09:00"}))
    assert order_bot(AttemptLedger(path))._submit_market_buy_once(10000) is None


def test_acknowledgement_failure_does_not_drop_an_actual_order(tmp_path):
    scanner = AttemptLedger(tmp_path/"ledger.json")
    bot = order_bot(scanner)
    with patch.object(scanner, "acknowledge_submission", side_effect=OSError("disk full")):
        assert bot._submit_market_buy_once(10000) == {"uuid": "market-1"}
    assert scanner.attempts["session:KRW-X:area"]["status"] == "submission_started"


def day_row(day, close=100., volume=100.):
    return dict(candle_date_time_utc=str(pd.Timestamp(day)), opening_price=100., high_price=max(101.,close),
                low_price=min(99.,close), trade_price=close, candle_acc_trade_volume=volume,
                candle_acc_trade_price=volume*close)


def test_daily_refresh_fetches_only_increment_and_replaces_forming_day(tmp_path):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json")
    before = kst("2026-11-17 08:59:59")
    after = kst("2026-11-17 09:00:01")
    rows = [day_row(t) for t in pd.date_range("2026-10-01", "2026-11-16", freq="D")][::-1]
    try:
        with patch("daily_anchor_attention_scan.kst", side_effect=lambda value=None: before if value is None else kst(value)), \
             patch.object(refresh,"_get",return_value=rows):
            initial, observed = refresh._fetch_daily(None, "KRW-X")
        assert observed == before
        with patch("daily_anchor_attention_scan.kst", side_effect=lambda value=None: after if value is None else kst(value)), \
             patch.object(refresh,"_get",return_value=[day_row("2026-11-17"),day_row("2026-11-16",110,200)]) as get:
            updated, observed = refresh._fetch_daily(None, "KRW-X")
        assert get.call_count == 1 and get.call_args.args[2]["count"] <= 3
        assert updated.loc[kst("2026-11-16 09:00"),"close"] == 110
        pd.testing.assert_frame_equal(updated.iloc[:-2], initial.iloc[:-1])
        assert observed == after
    finally:
        refresh.close()


def test_daily_request_crossing_close_keeps_preclose_asof(tmp_path):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json")
    before = kst("2026-11-17 08:59:59")
    after = kst("2026-11-17 09:00:01")
    try:
        with patch("daily_anchor_attention_scan.kst", side_effect=[before, after]), \
             patch.object(refresh,"_get",return_value=[day_row("2026-11-16")]):
            _, observed = refresh._fetch_daily(None,"KRW-X")
        assert observed == before
    finally:
        refresh.close()


def test_ready_daily_ticker_is_published_before_other_tickers_finish(tmp_path):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json")
    refresh.future = Future()  # another ticker's REST call is still blocked
    now = kst("2026-11-17 09:00:03")
    refresh.pending_slot = refresh_slot(now)
    record = dict(state="no_anchor", volume_areas=dict(daily_cutoff="2026-11-17T09:00:00+09:00"))
    refresh.progress.put(("KRW-READY",record,now))
    old = dict(state="no_anchor", volume_areas=dict(daily_cutoff="2026-11-16T09:00:00+09:00"))
    refresh.progress.put(("KRW-OLD",old,kst("2026-11-17 08:59")))
    try:
        data = refresh.poll(now)
        assert list(data["tickers"]) == ["KRW-READY"]
        assert snapshot_valid(data, now)
        assert "refresh_slot" not in data
        assert not refresh.future.done()
    finally:
        refresh.close()


def test_daily_clock_runs_even_if_main_scan_is_busy(tmp_path):
    entered = Event()
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json", scan=lambda: entered.set() or {})
    try:
        refresh.start()
        assert entered.wait(2)
    finally:
        refresh.close()


def test_failed_daily_ticker_retries_without_rebuilding_ready_tickers(tmp_path):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json", scan=lambda: {})
    refresh.executor.shutdown()
    refresh.executor = Mock()
    now = kst("2026-11-17 09:00:03")
    refresh.pending_slot = refresh_slot(now)
    refresh.future = Future()
    record = dict(state="no_anchor", volume_areas=dict(daily_cutoff=refresh.pending_slot.isoformat()))
    refresh.future.set_result(refresh._payload({"KRW-READY":record}, ["KRW-FAILED"], now))
    try:
        refresh.poll(now)
        refresh.executor.submit.assert_not_called()
        refresh.poll(now+pd.Timedelta(seconds=11))
        assert refresh._scan_targets == {"KRW-FAILED"}
        assert list(refresh._scan_seed) == ["KRW-READY"]
        assert refresh.executor.submit.call_count == 1
    finally:
        refresh.close()


@pytest.mark.parametrize("failed", [[], ["KRW-FAILED"]])
def test_late_daily_progress_preserves_completed_slot_and_retry_scope(tmp_path, failed):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json", scan=lambda: {})
    refresh.executor.shutdown()
    refresh.executor = Mock()
    refresh.executor.submit.return_value = Future()
    now = kst("2026-11-18 09:23:21")
    refresh.pending_slot = refresh_slot(now)
    record = dict(state="no_anchor", volume_areas=dict(daily_cutoff=session_open(now).isoformat()))
    result = refresh._payload({"KRW-READY": record}, failed, now)
    future = Future()
    refresh.future = future

    def finish_after_queue_drain():
        # Model the worker publishing its last record between the queue drain
        # and the completion check, without relying on thread timing.
        refresh.progress.put(("KRW-READY", record, now))
        future.set_result(result)
        return True

    try:
        with patch.object(future, "done", side_effect=finish_after_queue_drain):
            completed = refresh.poll(now)
        assert completed["refresh_slot"] == refresh_slot(now).isoformat()
        assert not refresh.progress.empty()
        refresh.executor.submit.assert_not_called()

        published = refresh.poll(now+pd.Timedelta(seconds=1))
        assert published.get("refresh_slot") == completed["refresh_slot"]
        assert published["failed_tickers"] == failed
        assert published["tickers"] == completed["tickers"]
        assert refresh.progress.empty()
        refresh.executor.submit.assert_not_called()

        refresh.poll(now+pd.Timedelta(seconds=11))
        if failed:
            refresh.executor.submit.assert_called_once_with(refresh.scan)
            assert refresh._scan_targets == set(failed)
            assert refresh._scan_seed == completed["tickers"]
        else:
            refresh.executor.submit.assert_not_called()
            assert refresh.future is None
    finally:
        refresh.close()


@pytest.mark.parametrize("boundary", ["2026-11-18 08:20", "2026-11-18 09:00"])
def test_late_daily_progress_does_not_suppress_next_scheduled_refresh(tmp_path, boundary):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json", scan=lambda: {})
    refresh.executor.shutdown()
    refresh.executor = Mock()
    refresh.executor.submit.return_value = Future()
    now = kst(boundary)
    before = now-pd.Timedelta(seconds=1)
    record = dict(state="no_anchor", volume_areas=dict(daily_cutoff=session_open(before).isoformat()))
    refresh.payload = refresh._payload({"KRW-READY": record}, [], before)
    refresh.payload["refresh_slot"] = refresh_slot(before).isoformat()
    refresh.pending_slot = refresh_slot(before)
    refresh.progress.put(("KRW-READY", record, before))
    try:
        refresh.poll(now)
        assert refresh.payload.get("refresh_slot") == refresh_slot(before).isoformat()
        assert refresh.pending_slot == refresh_slot(now)
        refresh.executor.submit.assert_called_once_with(refresh.scan)
        assert refresh._scan_targets is None
        assert refresh._scan_seed == {}
    finally:
        refresh.close()


def test_active_ticker_is_refreshed_first_without_excluding_quiet_markets(tmp_path):
    refresh = DailyAnchorAttentionRefresh(path=tmp_path/"state.json")
    now = kst()
    end = (now-pd.Timedelta(hours=9)).normalize()+pd.Timedelta(hours=9)-pd.Timedelta(days=1)
    bars = pd.DataFrame(dict(open=100.,high=101.,low=99.,close=100.,volume=100.,value=1e4),
                        index=pd.date_range(end=end, periods=100, freq="D"))
    refresh.priority = lambda: {"KRW-Z-ACTIVE": 1e8}
    markets = [{"market": t,"market_event":{"warning":False}} for t in ("KRW-A-QUIET", "KRW-Z-ACTIVE")]
    try:
        with patch.object(refresh,"_get",return_value=markets), \
             patch.object(refresh,"_fetch_daily",return_value=(bars,now)) as fetch:
            result = refresh._scan()
        assert [call.args[1] for call in fetch.call_args_list] == ["KRW-Z-ACTIVE", "KRW-A-QUIET"]
        assert set(result["tickers"]) == {"KRW-A-QUIET","KRW-Z-ACTIVE"}
    finally:
        refresh.close()
