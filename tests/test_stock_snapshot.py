from datetime import datetime, timedelta
import json

import pytest

import stock_snapshot as feed
import ticker_selector as selector


def payload(at):
    day = at.date()
    bars = [[(day - timedelta(days=d)).isoformat(), 100, 102, 99, 101, 10]
            for d in reversed(range(20))]
    return dict(checked=at.isoformat(), result=dict(
        day=day.isoformat(), items=[dict(code="000001", quote=dict(close=101, volume=10))],
        charts={"000001": dict(bars=bars)}))


def send(path, data):
    return feed.receive(path, json.dumps(data).encode())


def test_heartbeat_checks_the_exact_snapshot_and_never_rewrites_payload(tmp_path):
    path = tmp_path / "example.json"
    at = datetime.now(feed.KST) - timedelta(seconds=2)
    data = payload(at)
    ack = send(path, data)
    version = feed.version(path)
    next_time = (at + timedelta(seconds=1)).isoformat()
    assert send(path, dict(checked=next_time, same="0" * 64)) == "FULL"
    assert feed.dashboard(path)["checked"] == data["checked"]
    assert send(path, dict(checked=next_time, same=ack.split()[1])) == ack
    assert feed.version(path) == version
    assert feed.dashboard(path)["checked"] == next_time
    with pytest.raises(ValueError):
        send(path, data)


def test_session_scoped_chart_cache_and_summary(tmp_path):
    path = tmp_path / "example.json"
    at = datetime.now(feed.KST) - timedelta(seconds=5)
    data = payload(at)
    send(path, data)
    day = data["result"]["day"]
    assert "charts" not in feed.dashboard(path)["result"]
    assert feed.chart(path, "000001", "2000-01-01") is None
    series = feed.chart(path, "000001", day)
    series["bars"].clear()
    data["result"].pop("charts")
    data["checked"] = (at + timedelta(seconds=1)).isoformat()
    send(path, data)
    assert len(feed.chart(path, "000001", day)["bars"]) == 20
    data["result"]["items"][0]["quote"]["close"] = 110
    send(path, data)
    assert feed.chart(path, "000001", day) is None


@pytest.mark.parametrize("index,value", [(0, "2000-01-01"), (2, 90), (4, 100), (5, -1)])
def test_bad_bars_cannot_replace_a_good_report(tmp_path, index, value):
    path = tmp_path / "example.json"
    data = payload(datetime.now(feed.KST))
    send(path, data)
    before = path.read_bytes()
    data["result"]["charts"]["000001"]["bars"][-1][index] = value
    with pytest.raises(ValueError):
        send(path, data)
    assert before == path.read_bytes()


def test_unlisted_and_warning_assets_are_not_scanned(monkeypatch):
    monkeypatch.setattr(selector, "_korean_names", {"KRW-X": "X", "KRW-Y": "Y"})
    monkeypatch.setattr(selector, "_warning_tickers", {"KRW-Y"})
    calls = []
    monkeypatch.setattr(selector, "_load_market_info", lambda force: calls.append(force) or True)
    audit = {}
    assert selector.build_universe(["KRW-X", "KRW-Y"], ["KRW-OLD", "KRW-X"], audit=audit) == ["KRW-X"]
    assert audit["unlisted_tickers"] == ["KRW-OLD"]
    assert calls == [False]
    monkeypatch.setattr(selector, "_load_market_info", lambda force: False)
    assert selector.build_universe(["KRW-NEW"], audit=audit) == []
    assert audit["market_info_unavailable"]
