"""Nonblocking daily watchlist refresh, independent of intraday entry permission."""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from threading import Event, RLock, Thread
from queue import Empty, Queue

import pandas as pd
import requests

from daily_anchor_attention import (
    CACHE_PATH, VERSION, AnchorAttentionConfig, kst, load_snapshot, next_refresh,
    refresh_slot, save_snapshot, session_open,
    snapshot_valid,
)
from upbit_rate_limiter import acquire_slot
VOLUME_AREAS_VERSION = VERSION


class DailyAnchorAttentionRefresh:
    def __init__(self, *, excluded=(), logger=None, path: Path = CACHE_PATH,
                 config: AnchorAttentionConfig = AnchorAttentionConfig(), scan=None):
        self.config = config
        self.excluded = set(excluded)
        self.logger = logger or logging.getLogger(__name__)
        self.path = path
        self.payload = load_snapshot(path)
        if self.payload.get("config") != asdict(config):
            self.payload = {}
        if self.payload.get("volume_areas_version") != VOLUME_AREAS_VERSION:
            self.payload = {}
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="daily-anchor")
        self.future = None
        self.pending_slot = None
        self.retry_after = kst("1970-01-01")
        self.stop = Event()
        self.scan = scan or self._scan
        self.cache_dir = path.parent / (path.stem + "_native_daily")
        self.progress = Queue()
        self._poll_lock = RLock()
        self._thread = None
        self.retry_tickers = set()
        self._scan_targets = None
        self._scan_seed = {}
        self.priority = lambda: {}

    def start(self):
        if self._thread is not None:
            return
        def service():
            while not self.stop.is_set():
                try:
                    self.poll()
                except Exception:
                    self.logger.exception("[DAILY_ANCHOR] refresh service error")
                self.stop.wait(1)
        self._thread = Thread(target=service, name="daily-anchor-clock", daemon=True)
        self._thread.start()

    def poll(self, now=None) -> dict:
        with self._poll_lock:
            return self._poll(now)

    def _poll(self, now=None) -> dict:
        now = kst(now)
        updated = []
        while True:
            try:
                ticker, record, observed_at = self.progress.get_nowait()
            except Empty:
                break
            # An old-session worker cannot publish pre-close data as today's.
            if session_open(observed_at) != session_open(now):
                continue
            records = {t: r for t, r in self.payload.get("tickers", {}).items()
                       if (r.get("volume_areas") or {}).get("daily_cutoff") == session_open(now).isoformat()}
            records[ticker] = record
            # The worker can finish after the queue drain. Late progress must
            # preserve the completed slot and its failure-only retry scope.
            payload = self._payload(records, self.payload.get("failed_tickers", []), now)
            if "refresh_slot" in self.payload:
                payload["refresh_slot"] = self.payload["refresh_slot"]
            self.payload = payload
            updated.append(ticker)
        if updated:
            self.logger.info("[DAILY_ANCHOR] incremental ready count=%s tickers=%s cutoff=%s",
                             len(updated), updated, session_open(now).isoformat())
        if self.future is not None and self.future.done():
            try:
                result = self.future.result()
                result["refresh_slot"] = self.pending_slot.isoformat()
                save_snapshot(result, self.path)
                self.payload = result
                self.retry_tickers = set(result.get("failed_tickers", []))
                if self.retry_tickers:
                    self.retry_after = now + pd.Timedelta(seconds=10)
                self.logger.info(
                    "[DAILY_ANCHOR] refreshed as_of=%s watch=%s scanned=%s failed=%s",
                    result["as_of"], result.get("watch_count", 0),
                    len(result["tickers"]), result.get("failed_tickers", []),
                )
            except Exception as exc:
                self.logger.warning("[DAILY_ANCHOR] refresh failed; original entries unchanged: %s", exc)
                self.retry_after = now + pd.Timedelta(minutes=10)
            finally:
                self.future = None
        slot = refresh_slot(now)
        if (self.future is None and not self.stop.is_set()
                and (now >= self.retry_after or self.pending_slot != slot)
                and (self.payload.get("refresh_slot") != slot.isoformat()
                     or not snapshot_valid(self.payload, now) or self.retry_tickers)):
            retry_only = self.payload.get("refresh_slot") == slot.isoformat() and self.retry_tickers
            self._scan_targets = set(self.retry_tickers) if retry_only else None
            self._scan_seed = dict(self.payload.get("tickers", {})) if retry_only else {}
            self.pending_slot = slot
            self.future = self.executor.submit(self.scan)
            self.logger.info("[DAILY_ANCHOR] background refresh started slot=%s", slot.isoformat())
        return self.payload

    def _get(self, session, endpoint, params):
        if self.stop.wait(0.25):
            raise RuntimeError("daily refresh stopped")
        acquire_slot()
        response = session.get("https://api.upbit.com/v1/" + endpoint, params=params, timeout=5)
        response.raise_for_status()
        body = response.json()
        if not isinstance(body, list):
            raise ValueError("invalid Upbit response")
        return body

    def _fetch_daily(self, session, ticker):
        cache_path = self.cache_dir / (ticker + ".pkl")
        cached = None
        if cache_path.exists():
            try:
                cached = pd.read_pickle(cache_path)
                if cached.empty or not isinstance(cached.index, pd.DatetimeIndex) or cached.index.tz is None:
                    cached = None
            except Exception:
                self.logger.warning("[DAILY_ANCHOR] invalid native cache; rebuilding %s", ticker)
        rows = []
        to = None
        observed_at = None
        while len(rows) < self.config.history_days + 1:
            params = {"market": ticker, "count": min(200, self.config.history_days + 1 - len(rows))}
            if cached is not None and to is None:
                elapsed_days = max(0, (session_open(kst())-cached.index[-1]).days)
                params["count"] = min(200, elapsed_days+2)
            if to is not None:
                params["to"] = to
            requested_at = kst()
            page = self._get(session, "candles/days", params)
            if observed_at is None:
                observed_at = requested_at
            if not page:
                break
            rows.extend(page)
            oldest = min(str(row["candle_date_time_utc"]) for row in page)
            if cached is not None and pd.Timestamp(oldest, tz="UTC") <= cached.index[-1]:
                break
            if to is not None and oldest + "+00:00" >= to:
                raise ValueError("daily pagination made no progress")
            to = oldest + "+00:00"
            if len(page) < params["count"]:
                break
        if not rows:
            raise ValueError("empty daily history")
        frame = pd.DataFrame(rows).rename(columns={
            "opening_price": "open", "high_price": "high", "low_price": "low",
            "trade_price": "close", "candle_acc_trade_volume": "volume",
            "candle_acc_trade_price": "value",
        })
        frame.index = pd.to_datetime(frame["candle_date_time_utc"], utc=True).dt.tz_convert("Asia/Seoul")
        if cached is not None:
            frame = pd.concat([cached, frame])
        frame = frame[~frame.index.duplicated(keep="last")].sort_index().tail(self.config.history_days+1)
        self.cache_dir.mkdir(parents=True, exist_ok=True)
        temporary = cache_path.with_suffix(".tmp")
        frame.to_pickle(temporary)
        temporary.replace(cache_path)
        return frame, observed_at

    def _payload(self, records, failed, as_of):
        return {"version": VERSION, "as_of": as_of.isoformat(),
                "volume_areas_version": VOLUME_AREAS_VERSION,
                "valid_until": (next_refresh(as_of) + pd.Timedelta(minutes=30)).isoformat(),
                "config": asdict(self.config), "tickers": records,
                "watch_count": sum(r.get("state") == "watch" for r in records.values()),
                "failed_tickers": failed}

    def _scan(self) -> dict:
        records, failed = dict(self._scan_seed), []
        started_slot = refresh_slot(kst())
        with requests.Session() as session:
            markets = self._get(session, "market/all", {"isDetails": "true"})
            if not markets:
                raise ValueError("empty market details")
            tickers = []
            for item in markets:
                ticker = str(item.get("market", ""))
                event = item.get("market_event")
                # Unknown warning status cannot enter this watchlist universe.
                if (ticker.startswith("KRW-") and ticker not in self.excluded
                        and isinstance(event, dict) and event.get("warning") is False
                        and str(item.get("market_warning", "NONE")) != "CAUTION"):
                    tickers.append(ticker)
            if not tickers:
                raise ValueError("no markets with known safe warning status")
            records = {t: r for t, r in records.items() if t in tickers}
            selected = sorted(set(tickers) if self._scan_targets is None else set(tickers) & self._scan_targets)
            remaining = set(selected)
            while remaining:
                if self.stop.is_set():
                    raise RuntimeError("daily refresh stopped")
                if refresh_slot(kst()) != started_slot:
                    self.logger.info("[DAILY_ANCHOR] refresh boundary changed; handing over to new session")
                    break
                try:
                    activity = self.priority()
                except Exception:
                    activity = {}
                ticker = min(remaining, key=lambda t: (-activity.get(t, 0), t))
                remaining.remove(ticker)
                try:
                    frame, observed_at = self._fetch_daily(session, ticker)
                    cutoff = session_open(observed_at)
                    closed = frame.loc[frame.index < cutoff]
                    record = dict(state="observed", bars=len(closed),
                                  volume_areas=dict(daily_cutoff=cutoff.isoformat()))
                    records[ticker] = record
                    self.progress.put((ticker, record, observed_at))
                except Exception as exc:
                    records.pop(ticker, None)
                    failed.append(ticker)
                    self.logger.warning("[DAILY_ANCHOR] %s unavailable: %s", ticker, exc)
        if not records:
            raise ValueError("all daily fetches failed")
        return self._payload(records, failed, kst())

    def close(self):
        self.stop.set()
        if self._thread is not None:
            self._thread.join()
        self.executor.shutdown(wait=True, cancel_futures=True)


if __name__ == "__main__":
    from ticker_selector import EXCLUDE_TICKERS

    logging.basicConfig(level=logging.INFO)
    refresh = DailyAnchorAttentionRefresh(excluded=EXCLUDE_TICKERS)
    try:
        payload = refresh._scan()
        payload["refresh_slot"] = refresh_slot(kst()).isoformat()
        save_snapshot(payload)
        print(f"watch={payload['watch_count']} failed={len(payload['failed_tickers'])} path={CACHE_PATH}")
    finally:
        refresh.close()
