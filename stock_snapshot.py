"""File-backed publication for a single local feed per directory.

The public schema carries session quotes and daily bars, not signals.
The reader never needs a connection to the producer or an exchange.
"""
from copy import deepcopy
from datetime import date, datetime, timedelta, timezone
import fcntl
from functools import lru_cache
import hashlib
import json
import math
import os
from pathlib import Path
import re
import tempfile

KST = timezone(timedelta(hours=9))
LIMIT = 2 * 1024 * 1024


def require(ok):
    if not ok:
        raise ValueError("Invalid snapshot")


def fields(row, names):
    require(isinstance(row, dict) and row.keys() == set(names.split()))


def validate_charts(result):
    charts = result.get("charts", {})
    candidates = {r["code"]: r for r in result["items"]}
    require(isinstance(charts, dict) and charts.keys() <= candidates.keys())
    for code, series in charts.items():
        fields(series, "bars")
        bars = series["bars"]
        require(isinstance(bars, list) and 20 <= len(bars) <= 300)
        previous = ""
        for bar in bars:
            require(isinstance(bar, list) and len(bar) == 6)
            day, op, hi, lo, close, volume = bar
            require(date.fromisoformat(day).isoformat() == day and day > previous)
            previous = day
            require(all(type(x) in (int, float) and math.isfinite(x) for x in bar[1:5]))
            require(0 < lo <= min(op, close) <= max(op, close) <= hi)
            require(type(volume) is int and volume >= 0)
        require(previous == result["day"])
        quote = candidates[code]["quote"]
        if quote:
            require(bars[-1][4:] == [quote["close"], quote["volume"]])


def validate(data):
    fields(data, "checked result")
    require(datetime.fromisoformat(data["checked"]).tzinfo == KST)
    result = data["result"]
    if result is None:
        return
    require(isinstance(result, dict) and set(result) in (
        {"day", "items"}, {"day", "items", "charts"}))
    require(date.fromisoformat(result["day"]).isoformat() == result["day"])
    require(date.fromisoformat(result["day"]) <= datetime.fromisoformat(data["checked"]).date())
    require(isinstance(result["items"], list))
    seen = set()
    for row in result["items"]:
        fields(row, "code quote")
        code = row["code"]
        require(isinstance(code, str) and re.fullmatch("[0-9]{6}", code) and code not in seen)
        seen.add(code)
        quote = row["quote"]
        fields(quote, "close volume")
        require(type(quote["close"]) in (int, float) and math.isfinite(quote["close"]) and quote["close"] > 0)
        require(type(quote["volume"]) is int and quote["volume"] >= 0)
    validate_charts(result)


def fingerprint(data):
    stable = {k: v for k, v in data.items() if k != "checked"}
    raw = json.dumps(stable, sort_keys=True, ensure_ascii=False, allow_nan=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode()).hexdigest()


def version(path):
    st = path.stat()
    return st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns


@lru_cache(maxsize=1)
def _validated(path, revision):
    with path.open("rb") as f:
        raw = f.read(LIMIT + 1)
    require(len(raw) <= LIMIT)
    data = json.loads(raw)
    validate(data)
    return data, fingerprint(data)


@lru_cache(maxsize=1)
def _heartbeat(path, revision):
    with path.open("rb") as f:
        data = json.loads(f.read(512))
    fields(data, "same checked")
    require(datetime.fromisoformat(data["checked"]).tzinfo == KST)
    return data


def _read(path):
    """Read-only snapshot. The writer publishes with os.replace across processes."""
    try:
        data, digest = _validated(path, version(path))
    except FileNotFoundError:
        return None
    # A missing or damaged heartbeat can only make the last good snapshot look older.
    path = path.with_name("heartbeat.json")
    try:
        beat = _heartbeat(path, version(path))
        if beat["same"] == digest and datetime.fromisoformat(beat["checked"]) > datetime.fromisoformat(data["checked"]):
            return {**data, "checked": beat["checked"]}
    except (OSError, TypeError, ValueError, OverflowError):
        pass
    return data


def dashboard(path):
    data = _read(path)
    if data is None:
        return None
    result = data["result"]
    if result:
        result = {k: v for k, v in result.items() if k != "charts"}
    age = datetime.now(KST) - datetime.fromisoformat(data["checked"])
    delayed = not -timedelta(minutes=2) <= age <= timedelta(minutes=25)
    return {**data, "result": deepcopy(result), "delayed": delayed}


def chart(path, code, day):
    data = _read(path)
    result = data and data["result"]
    if not result or result["day"] != day:
        return None
    return deepcopy(result.get("charts", {}).get(code))


def _write(path, payload):
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as out:
        tmp = Path(out.name)
        try:
            out.write(payload)
            out.flush()
            os.fchmod(out.fileno(), 0o600)
            os.fsync(out.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def receive(path, raw):
    require(len(raw) <= LIMIT)
    data = json.loads(raw)
    heartbeat = isinstance(data, dict) and "same" in data
    if heartbeat:
        fields(data, "same checked")
        require(len(raw) <= 512 and re.fullmatch("[a-f0-9]{64}", data["same"]))
    else:
        validate(data)
        result = data["result"]
    checked = datetime.fromisoformat(data["checked"])
    require(checked.tzinfo == KST and abs(datetime.now(KST) - checked) < timedelta(minutes=5))
    with (path.parent / ".writer.lock").open("a") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        previous = _read(path)
        if previous:
            require(checked >= datetime.fromisoformat(previous["checked"]))
        if heartbeat:
            if not previous or data["same"] != fingerprint(previous):
                return "FULL"
            if data["checked"] != previous["checked"]:
                _write(path.with_name("heartbeat.json"), raw)
            return "ACK " + data["same"]
        if previous:
            last = previous["result"]
            if not result:
                data["result"] = last
            elif last:
                require(result["day"] >= last["day"])
                if (result["day"], result["items"]) == (
                        last["day"], last["items"]) and last.get("charts"):
                    result["charts"] = {**last["charts"], **result.get("charts", {})}
        validate(data)
        payload = json.dumps(data, ensure_ascii=False, allow_nan=False, separators=(",", ":")).encode()
        require(len(payload) <= LIMIT)
        ack = "ACK " + fingerprint(data)
        if previous == data:
            return ack
        _write(path, payload)
        return ack
