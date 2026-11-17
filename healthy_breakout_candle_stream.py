#!/usr/bin/env python3
"""Upbit candle stream used as a low-latency transport for live strategies."""

from __future__ import annotations

import asyncio
from collections import OrderedDict
from concurrent.futures import ThreadPoolExecutor, as_completed
import json
import math
import queue
import threading
import time
import uuid
from typing import Any, Iterable, Optional

import pandas as pd


WS_URL = "wss://api.upbit.com/websocket/v1"


def _candle_time(
    message: dict[str, Any],
    *,
    minutes: int = 5,
) -> Optional[pd.Timestamp]:
    kst_value = message.get("candle_date_time_kst")
    if kst_value:
        timestamp = pd.Timestamp(kst_value)
        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert("Asia/Seoul").tz_localize(None)
        return timestamp.floor(f"{int(minutes)}min")
    utc_value = message.get("candle_date_time_utc")
    if not utc_value:
        return None
    timestamp = pd.Timestamp(utc_value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.tz_convert("Asia/Seoul").tz_localize(None).floor(
        f"{int(minutes)}min"
    )


def _candle_payload(
    message: dict[str, Any],
    *,
    minutes: int = 5,
) -> Optional[dict[str, Any]]:
    ticker = str(message.get("code") or "").upper()
    candle_time = _candle_time(message, minutes=minutes)
    if not ticker or candle_time is None:
        return None
    try:
        payload = {
            "ticker": ticker,
            "candle_time": candle_time,
            "open": float(message.get("opening_price")),
            "high": float(message.get("high_price")),
            "low": float(message.get("low_price")),
            "close": float(message.get("trade_price")),
            "volume": float(message.get("candle_acc_trade_volume")),
            "value": float(message.get("candle_acc_trade_price")),
            "exchange_timestamp_ms": int(message.get("timestamp") or 0),
            "received_at": time.time(),
        }
    except (TypeError, ValueError):
        return None
    if payload["close"] <= 0.0 or payload["volume"] < 0.0:
        return None
    return payload


class HealthyBreakoutCandleStream:
    """Keep a dynamic candle subscription and cache recent OHLCV locally."""

    def __init__(
        self,
        logger,
        *,
        url: str = WS_URL,
        minutes: int = 5,
        log_prefix: str = "HEALTHY_BREAKOUT",
        history_size: int = 240,
        emit_completed: bool = True,
        reset_on_disconnect: bool = False,
    ) -> None:
        if int(minutes) <= 0:
            raise ValueError("minutes must be positive")
        self.logger = logger
        self.url = url
        self.minutes = int(minutes)
        self.log_prefix = str(log_prefix)
        self.history_size = max(30, int(history_size))
        self.emit_completed = bool(emit_completed)
        self.reset_on_disconnect = bool(reset_on_disconnect)
        self._stop_event = threading.Event()
        self._subscription_changed = threading.Event()
        self._lock = threading.Lock()
        self._tickers: tuple[str, ...] = ()
        self._generation = 0
        self._connected = False
        self._connected_since = 0.0
        self._thread: Optional[threading.Thread] = None
        self._latest: dict[str, dict[str, Any]] = {}
        self._history: dict[
            str,
            OrderedDict[pd.Timestamp, dict[str, Any]],
        ] = {}
        self._completed: queue.Queue[dict[str, Any]] = queue.Queue(maxsize=1024)
        self._last_message_at = 0.0
        self._reconnects = 0

    @property
    def is_connected(self) -> bool:
        with self._lock:
            return bool(self._connected)

    def snapshot(self) -> dict[str, Any]:
        with self._lock:
            return {
                "connected": self._connected,
                "connected_since": self._connected_since,
                "tickers": len(self._tickers),
                "generation": self._generation,
                "last_message_at": self._last_message_at,
                "reconnects": self._reconnects,
                "queued": self._completed.qsize(),
                "history_ready": sum(
                    1 for rows in self._history.values() if len(rows) >= 30
                ),
            }

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._thread_main,
            name=f"{self.log_prefix.lower()}-m{self.minutes}-websocket",
            daemon=True,
        )
        self._thread.start()

    def stop(self, timeout: float = 5.0) -> None:
        self._stop_event.set()
        self._subscription_changed.set()
        thread = self._thread
        if thread is not None and thread.is_alive():
            thread.join(timeout=max(0.0, float(timeout)))

    def set_tickers(self, tickers: Iterable[str]) -> bool:
        normalized = tuple(sorted({str(ticker).upper() for ticker in tickers if ticker}))
        with self._lock:
            if normalized == self._tickers:
                return False
            removed = set(self._tickers) - set(normalized)
            self._tickers = normalized
            self._generation += 1
            if self.reset_on_disconnect:
                # The replacement subscription is not observing markets yet.
                self._connected = False
                self._connected_since = 0.0
                self._last_message_at = 0.0
                self._latest.clear()
                self._history.clear()
            for ticker in removed:
                self._latest.pop(ticker, None)
                self._history.pop(ticker, None)
        self._subscription_changed.set()
        return True

    def drain_completed(self, wait_sec: float = 0.0) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
        deadline = time.monotonic() + max(0.0, float(wait_sec))
        events: list[dict[str, Any]] = []
        while True:
            timeout = max(0.0, deadline - time.monotonic())
            try:
                event = self._completed.get(timeout=timeout if wait_sec > 0 else 0.0)
                events.append(event)
            except queue.Empty:
                break
            if wait_sec <= 0.0:
                while True:
                    try:
                        events.append(self._completed.get_nowait())
                    except queue.Empty:
                        break
                break
            if time.monotonic() >= deadline:
                break

        rows: dict[str, list[dict[str, Any]]] = {}
        latencies: list[float] = []
        for event in events:
            ticker = str(event["ticker"])
            rows.setdefault(ticker, []).append(event)
            exchange_ms = int(event.get("exchange_timestamp_ms") or 0)
            if exchange_ms > 0:
                latencies.append(max(0.0, event["received_at"] * 1000.0 - exchange_ms))
        frames: dict[str, pd.DataFrame] = {}
        for ticker, ticker_rows in rows.items():
            frame = pd.DataFrame(ticker_rows).set_index("candle_time")
            frames[ticker] = frame[["open", "high", "low", "close", "volume", "value"]]
        return frames, {
            "events": len(events),
            "tickers": len(frames),
            "max_receive_latency_ms": max(latencies) if latencies else None,
        }

    def history_tickers(self, *, min_bars: int = 30) -> set[str]:
        required = max(1, int(min_bars))
        with self._lock:
            return {
                ticker
                for ticker, rows in self._history.items()
                if len(rows) >= required
            }

    def clear_history(self, tickers: Optional[Iterable[str]] = None) -> int:
        """Drop cached candles that may span a WebSocket delivery gap."""
        normalized = (
            None
            if tickers is None
            else {str(ticker).upper() for ticker in tickers if ticker}
        )
        with self._lock:
            targets = (
                set(self._history) | set(self._latest)
                if normalized is None
                else normalized
            )
            cleared = sum(
                1
                for ticker in targets
                if ticker in self._history or ticker in self._latest
            )
            for ticker in targets:
                self._history.pop(ticker, None)
                self._latest.pop(ticker, None)
            if normalized is None:
                self._last_message_at = 0.0
        return cleared

    def seed_history(self, ticker: str, frame: Optional[pd.DataFrame]) -> int:
        """Merge one REST snapshot without overwriting fresher WebSocket rows."""
        if frame is None or frame.empty:
            return 0
        normalized_ticker = str(ticker).upper()
        seed_rows: OrderedDict[pd.Timestamp, dict[str, Any]] = OrderedDict()
        for candle_time, row in frame.tail(self.history_size).iterrows():
            try:
                stamp = pd.Timestamp(candle_time)
                if stamp.tzinfo is not None:
                    stamp = stamp.tz_convert("Asia/Seoul").tz_localize(None)
                stamp = stamp.floor(f"{self.minutes}min")
                seed_rows[stamp] = {
                    "ticker": normalized_ticker,
                    "candle_time": stamp,
                    "open": float(row["open"]),
                    "high": float(row["high"]),
                    "low": float(row["low"]),
                    "close": float(row["close"]),
                    "volume": float(row["volume"]),
                    "value": float(
                        row.get("value", float(row["close"]) * float(row["volume"]))
                    ),
                    "exchange_timestamp_ms": 0,
                    "received_at": 0.0,
                }
            except (KeyError, TypeError, ValueError):
                continue
        with self._lock:
            if normalized_ticker not in self._tickers:
                return 0
            merged = OrderedDict(seed_rows)
            for stamp, payload in self._history.get(
                normalized_ticker,
                OrderedDict(),
            ).items():
                merged[stamp] = payload
            self._history[normalized_ticker] = OrderedDict(
                sorted(merged.items())[-self.history_size :]
            )
            return len(self._history[normalized_ticker])

    def warm_history(
        self,
        tickers: Iterable[str],
        fetch_candles,
        *,
        count: int = 200,
        workers: int = 8,
    ) -> dict[str, Any]:
        """Warm the local cache once; live scans never fall back to blocking REST."""
        normalized = sorted({str(ticker).upper() for ticker in tickers if ticker})
        ready_tickers: list[str] = []
        failed_tickers: list[str] = []
        errors: list[str] = []

        def fetch_one(ticker: str):
            return ticker, fetch_candles(ticker, int(count))

        with ThreadPoolExecutor(max_workers=max(1, int(workers))) as executor:
            futures = {executor.submit(fetch_one, ticker): ticker for ticker in normalized}
            for future in as_completed(futures):
                ticker = futures[future]
                try:
                    _, frame = future.result()
                    if self.seed_history(ticker, frame) >= 30:
                        ready_tickers.append(ticker)
                    else:
                        failed_tickers.append(ticker)
                        errors.append(f"{ticker}:no_usable_history")
                except Exception as exc:
                    failed_tickers.append(ticker)
                    errors.append(f"{ticker}:{type(exc).__name__}:{exc}")
        return {
            "requested": len(normalized),
            "ready": len(ready_tickers),
            "ready_tickers": sorted(ready_tickers),
            "failed_tickers": sorted(failed_tickers),
            "errors": len(errors),
            "error_details": errors[:10],
        }

    def get_history(self, ticker: str, count: int = 200) -> Optional[pd.DataFrame]:
        normalized_ticker = str(ticker).upper()
        with self._lock:
            rows = list(self._history.get(normalized_ticker, OrderedDict()).values())
        if not rows:
            return None
        frame = pd.DataFrame(rows[-max(1, int(count)) :]).set_index("candle_time")
        return frame[["open", "high", "low", "close", "volume", "value"]].sort_index()

    def freeze(self) -> dict[str, Any]:
        """Copy delivery state and native rows atomically, without pandas work."""
        with self._lock:
            return dict(minutes=self.minutes, history_size=self.history_size, tickers=self._tickers,
                        connected=self._connected, connected_since=self._connected_since,
                        generation=self._generation, reconnects=self._reconnects,
                        last_message_at=self._last_message_at,
                        history={ticker: [(stamp, dict(row)) for stamp, row in rows.items()]
                                 for ticker, rows in self._history.items()})

    def recent_activity_snapshot(self, max_age=120):
        """Refresh priority only; forming volume never authorizes a trade."""
        now = time.time()
        with self._lock:
            if not self._connected:
                return {}
            return {ticker: row["value"] for ticker, row in self._latest.items()
                    if 0 <= now-row["received_at"] <= max_age
                    and math.isfinite(row["value"]) and row["value"] >= 0}

    @classmethod
    def from_frozen(cls, payload, logger):
        stream = cls(logger, minutes=payload["minutes"], history_size=payload["history_size"])
        stream._tickers = tuple(payload["tickers"])
        for key in ("connected", "connected_since", "generation", "reconnects", "last_message_at"):
            setattr(stream, "_"+key, payload[key])
        stream._history = {ticker: OrderedDict((stamp, dict(row)) for stamp, row in rows)
                           for ticker, rows in payload["history"].items()}
        return stream

    def completed_value_snapshot(self, now: Any, *, window_minutes: int = 5) -> dict[str, float]:
        """Cheap necessary-condition input, not a signal or entry permission.

        Return actual traded value in the same completed M1 prefix used by the
        anchor detector. Unknown/invalid values stay eligible for full validation.
        """
        if self.minutes != 1:
            raise ValueError("completed value snapshot requires native M1")
        cutoff = pd.Timestamp(now)
        if cutoff.tzinfo is not None:
            cutoff = cutoff.tz_convert("Asia/Seoul").tz_localize(None)
        cutoff = cutoff.floor("min")
        start = (cutoff - pd.Timedelta(minutes=1)).floor(f"{window_minutes}min")
        with self._lock:
            rows = {ticker: tuple(history.items()) for ticker, history in self._history.items()}
        totals = {}
        for ticker, history in rows.items():
            values = []
            for stamp, row in history:
                if start <= stamp < cutoff:
                    value = float(row["value"])
                    if not math.isfinite(value) or value < 0:
                        values = [float("inf")]
                        break
                    values.append(value)
            totals[ticker] = math.fsum(values)
        return totals

    def completed_history_snapshot(
        self, now: Any, *, tickers: Optional[Iterable[str]] = None,
    ) -> tuple[dict[str, pd.DataFrame], dict[str, Any]]:
        """Freeze native completed candles and their delivery epoch together."""
        requested = None if tickers is None else frozenset(tickers)
        cutoff = pd.Timestamp(now)
        if cutoff.tzinfo is not None:
            cutoff = cutoff.tz_convert("Asia/Seoul").tz_localize(None)
        with self._lock:
            transport = {
                "connected": self._connected,
                "connected_since": self._connected_since,
                "generation": self._generation,
                "reconnects": self._reconnects,
                "last_message_at": self._last_message_at,
            }
            transport["retained_from"] = {
                ticker: next(iter(history))
                for ticker, history in self._history.items()
                if (requested is None or ticker in requested) and len(history) >= self.history_size
            }
            rows = {
                ticker: [dict(row) for row in history.values()]
                for ticker, history in self._history.items()
                if requested is None or ticker in requested
            } if self._connected else {}
        frames = {}
        duration = pd.Timedelta(minutes=self.minutes)
        for ticker, history in rows.items():
            completed = [
                row for row in history
                if row["candle_time"] + duration <= cutoff
            ]
            if completed:
                frame = pd.DataFrame(completed).set_index("candle_time")
                frames[ticker] = frame[
                    ["open", "high", "low", "close", "volume", "value"]
                ].sort_index()
        return frames, transport

    def _mark_disconnected(self) -> None:
        with self._lock:
            self._connected = False
            self._connected_since = 0.0
            if self.reset_on_disconnect:
                self._history.clear()
                self._latest.clear()
                self._last_message_at = 0.0

    def _handle_message(
        self,
        message: dict[str, Any],
        *,
        generation: Optional[int] = None,
    ) -> None:
        payload = _candle_payload(message, minutes=self.minutes)
        if payload is None:
            return
        ticker = str(payload["ticker"])
        with self._lock:
            if generation is not None and int(generation) != self._generation:
                return
            if ticker not in self._tickers:
                return
            previous = self._latest.get(ticker)
            self._last_message_at = float(payload["received_at"])
            current_time = pd.Timestamp(payload["candle_time"])
            if previous is not None:
                previous_time = pd.Timestamp(previous["candle_time"])
                if current_time < previous_time:
                    return
            history = self._history.setdefault(ticker, OrderedDict())
            history[current_time] = payload
            while len(history) > self.history_size:
                history.popitem(last=False)
            if previous is None:
                self._latest[ticker] = payload
                return
            previous_time = pd.Timestamp(previous["candle_time"])
            if current_time == previous_time:
                self._latest[ticker] = payload
                return
            self._latest[ticker] = payload
        if not self.emit_completed:
            return
        try:
            self._completed.put_nowait(previous)
        except queue.Full:
            try:
                self._completed.get_nowait()
            except queue.Empty:
                pass
            self._completed.put_nowait(previous)
            self.logger.warning(
                f"[{self.log_prefix}][WS] completed candle queue overflow"
            )

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run())
        except Exception as exc:
            self.logger.error(
                f"[{self.log_prefix}][WS] thread stopped: {type(exc).__name__}: {exc}"
            )

    async def _run(self) -> None:
        try:
            import websockets
        except ImportError:
            self.logger.error(
                f"[{self.log_prefix}][WS] websockets dependency unavailable"
            )
            return
        while not self._stop_event.is_set():
            with self._lock:
                tickers = self._tickers
                generation = self._generation
            if not tickers:
                self._subscription_changed.clear()
                await asyncio.to_thread(self._subscription_changed.wait, 0.5)
                continue
            try:
                subscription = [
                    {"ticket": str(uuid.uuid4())},
                    {
                        "type": f"candle.{self.minutes}m",
                        "codes": list(tickers),
                        "is_only_realtime": False,
                    },
                    {"format": "DEFAULT"},
                ]
                async with websockets.connect(
                    self.url,
                    ping_interval=20,
                    ping_timeout=20,
                    max_queue=4096,
                    close_timeout=5,
                ) as websocket:
                    await websocket.send(json.dumps(subscription))
                    with self._lock:
                        if self.reset_on_disconnect and generation != self._generation:
                            continue
                        self._connected = True
                        self._connected_since = time.time()
                    self.logger.info(
                        f"[{self.log_prefix}][WS] connected tickers={len(tickers)}"
                    )
                    self._subscription_changed.clear()
                    while not self._stop_event.is_set():
                        with self._lock:
                            changed = generation != self._generation
                        if changed or self._subscription_changed.is_set():
                            break
                        try:
                            raw = await asyncio.wait_for(websocket.recv(), timeout=0.25)
                        except asyncio.TimeoutError:
                            continue
                        if isinstance(raw, bytes):
                            raw = raw.decode("utf-8")
                        self._handle_message(json.loads(raw), generation=generation)
            except Exception as exc:
                self._mark_disconnected()
                with self._lock:
                    self._reconnects += 1
                self.logger.warning(
                    f"[{self.log_prefix}][WS] reconnect: {type(exc).__name__}: {exc}"
                )
                await asyncio.to_thread(self._stop_event.wait, 1.0)
            finally:
                self._mark_disconnected()
