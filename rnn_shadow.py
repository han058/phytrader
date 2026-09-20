"""Persistent, asynchronous holding observations. This module has no order API."""
from __future__ import annotations

import argparse
from collections import OrderedDict
import hashlib
import json
import logging
from pathlib import Path
import queue
import re
import sqlite3
import threading
import time

import numpy as np
import pandas as pd
import requests

from rnn_shadow_model import (
    PortableGRU, epoch, from_epoch, kst, position_context, sequence,
)
from upbit_rate_limiter import acquire_slot
from rnn_shadow_slack import SlackWorker, install as install_slack, queue_prediction, queue_outcome

ROOT = Path(__file__).resolve().parent
MAX_SNAPSHOT_AGE = 45
EXCLUDED = set()


def identity(ticker, entry_type, entry_time):
    return f"{ticker}|{entry_type}|{kst(entry_time).isoformat()}"


def json_text(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(",", ":"))


def full_bid_vwap(book, quantity, now):
    if not book or quantity <= 0:
        return None
    timestamp = float(book.get("timestamp", 0))/1000
    if not 0 <= now-timestamp <= 3:
        return None
    remaining, proceeds = float(quantity), 0.
    for row in book.get("orderbook_units", []):
        price, size = float(row.get("bid_price", 0)), float(row.get("bid_size", 0))
        if not np.isfinite([price, size]).all() or price <= 0 or size < 0:
            return None
        filled = min(size, remaining)
        proceeds += filled*price
        remaining -= filled
        if remaining <= max(1e-12, quantity*1e-12):
            return proceeds/quantity
    return None


class PublicReader:
    """Fixed-host GETs, bounded timeouts, and the existing shared rate limiter."""

    def __init__(self):
        self.session = requests.Session()

    def _get(self, path, params):
        acquire_slot()
        response = self.session.get("https://api.upbit.com/v1/"+path,
                                    params=params, timeout=(3, 5))
        response.raise_for_status()
        return response.json()

    def candles(self, ticker, end):
        if not re.fullmatch(r"KRW-[A-Z0-9]+", ticker):
            raise ValueError("invalid_ticker")
        utc = kst(end).tz_localize("Asia/Seoul").tz_convert("UTC")
        rows = self._get("candles/minutes/5", dict(market=ticker, count=100,
                         to=utc.strftime("%Y-%m-%dT%H:%M:%SZ")))
        frame = pd.DataFrame(rows).rename(columns={
            "opening_price": "open", "high_price": "high", "low_price": "low",
            "trade_price": "close", "candle_acc_trade_volume": "volume",
            "candle_acc_trade_price": "value",
        })
        if frame.empty:
            raise ValueError("missing_candles")
        frame.index = pd.to_datetime(frame["candle_date_time_kst"])
        return frame[["open", "high", "low", "close", "volume", "value"]].sort_index()

    def book(self, ticker):
        rows = self._get("orderbook", dict(markets=ticker))
        return rows[0] if rows else None


class Store:
    def __init__(self, directory, slack_interval=0):
        directory = Path(directory)
        directory.mkdir(parents=True, exist_ok=True)
        self.db = sqlite3.connect(directory/"observations.sqlite3", timeout=2)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS observations (
            id TEXT PRIMARY KEY, ticker TEXT NOT NULL, position_id TEXT NOT NULL,
            bar_end REAL NOT NULL, status TEXT NOT NULL, next_due REAL,
            payload TEXT NOT NULL, outcomes TEXT NOT NULL DEFAULT '{}')""")
        self.db.execute("CREATE INDEX IF NOT EXISTS pending ON observations(next_due)")
        self.db.execute("""CREATE TABLE IF NOT EXISTS fills (
            id TEXT PRIMARY KEY, position_id TEXT NOT NULL, payload TEXT NOT NULL)""")
        install_slack(self.db)
        self.db.commit()
        self.slack_interval = slack_interval

    def add(self, payload):
        snapshot = payload["position"]
        key = "|".join([snapshot["position_id"], str(payload["bar_end"]), payload["model_version"]])
        key = hashlib.sha256(key.encode()).hexdigest()
        due = payload["bar_end"]+15*60+5 if payload["status"] == "ok" else None
        with self.db:
            changed = self.db.execute(
                "INSERT OR IGNORE INTO observations(id,ticker,position_id,bar_end,status,next_due,payload) "
                "VALUES(?,?,?,?,?,?,?)", (key, snapshot["ticker"], snapshot["position_id"],
                payload["bar_end"], payload["status"], due, json_text(payload))).rowcount
            if changed:
                queue_prediction(self.db, key, payload, self.slack_interval)
        return bool(changed)

    def add_fill(self, payload):
        data = json_text(payload)
        key = hashlib.sha256(data.encode()).hexdigest()
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO fills VALUES(?,?,?)",
                            (key, payload["position_id"], data))

    def due(self, now, limit=36):
        return self.db.execute(
            "SELECT id,payload,outcomes FROM observations WHERE next_due<=? "
            "ORDER BY next_due LIMIT ?", (now, limit)).fetchall()

    def update(self, key, outcomes, next_due):
        with self.db:
            self.db.execute("UPDATE observations SET outcomes=?, next_due=? WHERE id=?",
                            (json_text(outcomes), next_due, key))
            if self.slack_interval > 0:
                queue_outcome(self.db, key, outcomes)


def label_outcomes(payload, raw, now, existing=None):
    """Strict completed-bar mark labels; no fill or missing-bar interpolation."""
    outcomes = dict(existing or {})
    at = payload["bar_end"]
    ref = payload["reference_price"]
    frame = raw.copy()
    frame.index = pd.DatetimeIndex([kst(t) for t in frame.index])
    frame = frame.loc[~frame.index.duplicated(keep="last")].sort_index()
    for minutes in (15, 30, 60):
        if str(minutes) in outcomes or now < at+minutes*60+5:
            continue
        index = pd.date_range(from_epoch(at), periods=minutes//5, freq="5min")
        if not index.isin(frame.index).all():
            outcomes[str(minutes)] = dict(status="censored", reason="missing_candles")
            continue
        future = frame.loc[index, ["open", "high", "low", "close"]]
        if (not np.isfinite(future.to_numpy()).all() or (future <= 0).any().any()
                or (future.low > future[["open", "close"]].min(axis=1)).any()
                or (future.high < future[["open", "close"]].max(axis=1)).any()):
            outcomes[str(minutes)] = dict(status="censored", reason="invalid_candles")
            continue
        terminal = float(future.close.iloc[-1])
        result = dict(status="observed", basis="m5_mark_not_fill", close=terminal,
                      return_pct=(terminal/ref-1)*100,
                      mfe_pct=(float(future.high.max())/ref-1)*100,
                      mae_pct=(float(future.low.min())/ref-1)*100)
        bid = payload.get("current_bid_vwap")
        if bid:
            result["future_mark_vs_current_bid_pct"] = (terminal/bid-1)*100
        entry = payload["position"]["entry_price"]
        fee = payload["position"]["fee_rate"]
        result["remaining_position_mark_net_pct"] = (terminal*(1-fee)/(entry*(1+fee))-1)*100
        outcomes[str(minutes)] = result
    pending = [at+m*60+5 for m in (15, 30, 60) if str(m) not in outcomes]
    return outcomes, min(pending) if pending else None


class ShadowService:
    def __init__(self, directory, model_dir, *, reader=None, logger=None, clock=time.time,
                 slack_interval=0):
        self.directory, self.model_dir = Path(directory), Path(model_dir)
        self.reader = reader or PublicReader()
        self.logger = logger or logging.getLogger("rnn_shadow")
        self.clock = clock
        self.queue = queue.Queue(maxsize=128)
        self.stop_event = threading.Event()
        self.worker = None
        self.model = None
        self.store = None
        self.last_model_attempt = 0.
        self.cache = OrderedDict()
        self.dropped = 0
        self.last_error_log = 0.
        self.pending_write = None
        self.slack_interval = slack_interval
        self.slack_worker = None

    def start(self):
        if self.worker is None:
            self.worker = threading.Thread(target=self._run, daemon=True, name="rnn-holding-shadow")
            self.worker.start()
        return self

    def offer(self, kind, payload):
        # The holding/settlement thread never performs file, network, or model work.
        try:
            self.queue.put_nowait((kind, dict(payload)))
            return True
        except queue.Full:
            self.dropped += 1
            return False

    def _candles(self, ticker, end):
        key = (ticker, str(end))
        cached = self.cache.get(key)
        if cached is not None:
            return cached
        value = self.reader.candles(ticker, end)
        self.cache[key] = value
        while len(self.cache) > 64:
            self.cache.popitem(last=False)
        return value

    def observe(self, snapshot):
        if self.pending_write is not None:
            self.persist_pending()
        now = self.clock()
        at = epoch(from_epoch(snapshot["observed_ts"]).floor("5min"))
        result = dict(position=snapshot, bar_end=at, recorded_ts=now,
                      mode="shadow_only", status="unavailable", model_version="unloaded")
        try:
            if snapshot["ticker"] in EXCLUDED:
                return None
            if not 0 <= now-snapshot["observed_ts"] <= MAX_SNAPSHOT_AGE or now-at > MAX_SNAPSHOT_AGE:
                raise ValueError("stale_position_snapshot")
            if snapshot.get("cohort") not in {"group_a", "group_b"}:
                raise ValueError("unsupported_signal")
            if snapshot.get("partial_taken") or snapshot.get("extra_buy_count", 0):
                raise ValueError("modified_position_not_in_training")
            if self.model is None:
                if now-self.last_model_attempt >= 60:
                    self.last_model_attempt = now
                    self.model = PortableGRU(self.model_dir)
                if self.model is None:
                    raise ValueError("model_unavailable")
            result["model_version"] = self.model.version
            end = from_epoch(at)
            raw = self._candles(snapshot["ticker"], end)
            btc = raw if snapshot["ticker"] == "KRW-BTC" else self._candles("KRW-BTC", end)
            x, ref = sequence(raw, btc, end)
            context = position_context(snapshot, ref, at)
            prediction = self.model.predict(x, context)
            book = None
            try:
                book = self.reader.book(snapshot["ticker"])
            except Exception:
                pass
            finished = self.clock()
            if finished-at > MAX_SNAPSHOT_AGE:
                raise ValueError("inference_expired")
            bid = full_bid_vwap(book, snapshot["quantity"], finished)
            projections = {}
            fee, entry = snapshot["fee_rate"], snapshot["entry_price"]
            for minutes in (15, 30, 60):
                price = ref*(1+prediction["point_pct"][f"return{minutes}"]/100)
                projections[str(minutes)] = dict(
                    mark_price=price,
                    remaining_position_mark_net_pct=(price*(1-fee)/(entry*(1+fee))-1)*100,
                    future_mark_vs_current_bid_pct=(price/bid-1)*100 if bid else None,
                )
            result.update(status="ok", reference_price=ref, prediction=prediction,
                          projections=projections, current_bid_vwap=bid,
                          quote_timestamp_ms=book.get("timestamp") if book else None,
                          sequence=x.tolist(), context=context.tolist(),
                          inference_completed_ts=finished,
                          future_exit_basis="candle_mark_no_future_spread")
        except Exception as exc:
            result["reason"] = f"{type(exc).__name__}: {exc}"
        self.pending_write = ("snapshot", result)
        self.persist_pending()
        return result

    def persist_pending(self):
        if self.pending_write is None:
            return
        kind, record = self.pending_write
        if kind == "fill":
            self.store.add_fill(record)
        elif self.store.add(record):
            self.logger.info("RNN shadow: ticker=%s status=%s model=%s reason=%s",
                             record["position"]["ticker"], record["status"], record["model_version"],
                             record.get("reason", "observation_recorded"))
        self.pending_write = None

    def resolve(self):
        now = self.clock()
        for key, text, existing in self.store.due(now):
            payload, outcomes = json.loads(text), json.loads(existing)
            due_horizons = [m for m in (15, 30, 60) if str(m) not in outcomes
                            and now >= payload["bar_end"]+m*60+5]
            if not due_horizons:
                continue
            end = from_epoch(payload["bar_end"]+max(due_horizons)*60)
            try:
                raw = self._candles(payload["position"]["ticker"], end)
                outcomes, next_due = label_outcomes(payload, raw, now, outcomes)
            except Exception:
                # A transport failure is retried and is not labeled as a market outcome.
                if now-payload["bar_end"] < 7*24*3600:
                    self.store.update(key, outcomes, now+300)
                    continue
                for m in (15, 30, 60):
                    outcomes.setdefault(str(m), dict(status="censored", reason="fetch_expired_7d"))
                next_due = None
            self.store.update(key, outcomes, next_due)

    def _run(self):
        next_resolution = 0.
        while not self.stop_event.is_set():
            try:
                if self.store is None:
                    self.store = Store(self.directory, self.slack_interval)
                if self.slack_interval > 0 and self.slack_worker is None:
                    self.slack_worker = SlackWorker(self.directory, self.stop_event, self.logger,
                                                    self.slack_interval).start()
                # Retry the exact completed record, never recompute it with later prices.
                if self.pending_write is not None:
                    self.persist_pending()
                try:
                    kind, snapshot = self.queue.get(timeout=1)
                    if kind == "fill":
                        self.pending_write = ("fill", snapshot)
                        self.persist_pending()
                    else:
                        self.observe(snapshot)
                except queue.Empty:
                    pass
                if self.clock() >= next_resolution:
                    self.resolve()
                    next_resolution = self.clock()+30
            except Exception as exc:
                if self.clock()-self.last_error_log >= 60:
                    self.logger.warning("RNN shadow worker error: %s", exc)
                    self.last_error_log = self.clock()
                self.stop_event.wait(5)
        if self.store is not None:
            self.store.db.close()


_services = {}
_lock = threading.Lock()


def service_for(config, logger=None):
    if not getattr(config, "rnn_shadow_enabled", False):
        return None
    mode = "dry" if getattr(config, "dry_run", True) else "live"
    directory = ROOT/str(getattr(config, "rnn_shadow_state_dir", "rnn_shadow_state"))/mode
    model_dir = ROOT/str(getattr(config, "rnn_shadow_model_dir", "models/rnn_holding_shadow/v1"))
    key = (str(directory.resolve()), str(model_dir.resolve()))
    with _lock:
        if key not in _services:
            interval = (max(300, int(getattr(config, "rnn_shadow_slack_interval_sec", 900)))
                        if getattr(config, "rnn_shadow_slack_enabled", False) is True else 0)
            _services[key] = ShadowService(directory, model_dir, logger=logger,
                                           slack_interval=interval).start()
        return _services[key]


def report(directory):
    path = Path(directory)/"observations.sqlite3"
    db = sqlite3.connect(path.resolve().as_uri()+"?mode=ro", uri=True)
    rows = db.execute("SELECT payload,outcomes,next_due FROM observations").fetchall()
    statuses, errors, campaigns = {}, {str(m): [] for m in (15, 30, 60)}, set()
    pending, censored = 0, 0
    for p, o, due in rows:
        p, o = json.loads(p), json.loads(o)
        statuses[p["status"]] = statuses.get(p["status"], 0)+1
        campaigns.add(p["position"]["position_id"])
        pending += due is not None
        for horizon, outcome in o.items():
            if outcome["status"] == "observed":
                pred = p["prediction"]["point_pct"][f"return{horizon}"]
                errors[horizon].append(abs(pred-outcome["return_pct"]))
            else:
                censored += 1
    fills = db.execute("SELECT COUNT(*) FROM fills").fetchone()[0]
    has_notifications = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' "
                                   "AND name='shadow_notifications'").fetchone()
    notifications = (dict(db.execute("SELECT status,COUNT(*) FROM shadow_notifications GROUP BY status"))
                     if has_notifications else {})
    db.close()
    return dict(mode="shadow_only", observations=len(rows), campaigns=len(campaigns),
                statuses=statuses, pending=pending, censored_horizons=censored, fill_events=fills,
                slack_notifications=notifications,
                horizon_error={h: dict(n=len(v), mean_absolute_error_pp=float(np.mean(v)) if v else None)
                               for h, v in errors.items()})


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--report", action="store_true", required=True)
    parser.add_argument("--state-dir", default=str(ROOT/"rnn_shadow_state/live"))
    args = parser.parse_args()
    print(json.dumps(report(args.state_dir), indent=2))
