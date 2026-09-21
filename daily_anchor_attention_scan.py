"""Nonblocking daily watchlist refresh, independent of intraday entry permission."""
from __future__ import annotations

import logging
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict
from pathlib import Path
from threading import Event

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

    def poll(self, now=None) -> dict:
        now = kst(now)
        if self.future is not None and self.future.done():
            try:
                result = self.future.result()
                result["refresh_slot"] = self.pending_slot.isoformat()
                save_snapshot(result, self.path)
                self.payload = result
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
        if (self.future is None and not self.stop.is_set() and now >= self.retry_after
                and (self.payload.get("refresh_slot") != slot.isoformat()
                     or not snapshot_valid(self.payload, now))):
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
        rows = []
        to = None
        observed_at = None
        while len(rows) < self.config.history_days + 1:
            params = {"market": ticker, "count": min(200, self.config.history_days + 1 - len(rows))}
            if to is not None:
                params["to"] = to
            page = self._get(session, "candles/days", params)
            if observed_at is None:
                observed_at = kst()
            if not page:
                break
            rows.extend(page)
            oldest = min(str(row["candle_date_time_utc"]) for row in page)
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
        return frame.sort_index(), observed_at

    def _scan(self) -> dict:
        records, failed = {}, []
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
            for ticker in sorted(set(tickers)):
                if self.stop.is_set():
                    raise RuntimeError("daily refresh stopped")
                try:
                    frame, observed_at = self._fetch_daily(session, ticker)
                    cutoff = session_open(observed_at)
                    closed = frame.loc[frame.index < cutoff]
                    record = dict(state="observed", bars=len(closed),
                                  volume_areas=dict(daily_cutoff=cutoff.isoformat()))
                    records[ticker] = record
                except Exception as exc:
                    failed.append(ticker)
                    self.logger.warning("[DAILY_ANCHOR] %s unavailable: %s", ticker, exc)
        if not records:
            raise ValueError("all daily fetches failed")
        as_of = kst()
        return {"version": VERSION, "as_of": as_of.isoformat(),
                "volume_areas_version": VOLUME_AREAS_VERSION,
                "valid_until": (next_refresh(as_of) + pd.Timedelta(minutes=30)).isoformat(),
                "config": asdict(self.config), "tickers": records,
                "watch_count": sum(r.get("state") == "watch" for r in records.values()),
                "failed_tickers": failed}

    def close(self):
        self.stop.set()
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
