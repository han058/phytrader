#!/usr/bin/env python3
"""ARMED-only Upbit M5 candle stream for healthy breakout execution."""

from __future__ import annotations

import asyncio
import json
import queue
import threading
import time
import uuid
from typing import Any, Iterable, Optional

import pandas as pd


WS_URL = "wss://api.upbit.com/websocket/v1"


def _candle_time(message: dict[str, Any]) -> Optional[pd.Timestamp]:
    kst_value = message.get("candle_date_time_kst")
    if kst_value:
        timestamp = pd.Timestamp(kst_value)
        if timestamp.tzinfo is not None:
            timestamp = timestamp.tz_convert("Asia/Seoul").tz_localize(None)
        return timestamp.floor("5min")
    utc_value = message.get("candle_date_time_utc")
    if not utc_value:
        return None
    timestamp = pd.Timestamp(utc_value)
    if timestamp.tzinfo is None:
        timestamp = timestamp.tz_localize("UTC")
    else:
        timestamp = timestamp.tz_convert("UTC")
    return timestamp.tz_convert("Asia/Seoul").tz_localize(None).floor("5min")


def _candle_payload(message: dict[str, Any]) -> Optional[dict[str, Any]]:
    ticker = str(message.get("code") or "").upper()
    candle_time = _candle_time(message)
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
    """Keep a dynamic candle.5m subscription and emit completed ARMED candles."""

    def __init__(self, logger, *, url: str = WS_URL) -> None:
        self.logger = logger
        self.url = url
        self._stop_event = threading.Event()
        self._subscription_changed = threading.Event()
        self._lock = threading.Lock()
        self._tickers: tuple[str, ...] = ()
        self._generation = 0
        self._connected = False
        self._thread: Optional[threading.Thread] = None
        self._latest: dict[str, dict[str, Any]] = {}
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
                "tickers": len(self._tickers),
                "generation": self._generation,
                "last_message_at": self._last_message_at,
                "reconnects": self._reconnects,
                "queued": self._completed.qsize(),
            }

    def start(self) -> None:
        if self._thread is not None and self._thread.is_alive():
            return
        self._stop_event.clear()
        self._thread = threading.Thread(
            target=self._thread_main,
            name="healthy-breakout-m5-websocket",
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
            for ticker in removed:
                self._latest.pop(ticker, None)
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

    def _handle_message(self, message: dict[str, Any]) -> None:
        payload = _candle_payload(message)
        if payload is None:
            return
        ticker = str(payload["ticker"])
        with self._lock:
            if ticker not in self._tickers:
                return
            previous = self._latest.get(ticker)
            self._last_message_at = float(payload["received_at"])
            if previous is None:
                self._latest[ticker] = payload
                return
            previous_time = pd.Timestamp(previous["candle_time"])
            current_time = pd.Timestamp(payload["candle_time"])
            if current_time < previous_time:
                return
            if current_time == previous_time:
                self._latest[ticker] = payload
                return
            self._latest[ticker] = payload
        try:
            self._completed.put_nowait(previous)
        except queue.Full:
            try:
                self._completed.get_nowait()
            except queue.Empty:
                pass
            self._completed.put_nowait(previous)
            self.logger.warning("[HEALTHY_BREAKOUT][WS] completed candle queue overflow")

    def _thread_main(self) -> None:
        try:
            asyncio.run(self._run())
        except Exception as exc:
            self.logger.error(
                f"[HEALTHY_BREAKOUT][WS] thread stopped: {type(exc).__name__}: {exc}"
            )

    async def _run(self) -> None:
        try:
            import websockets
        except ImportError:
            self.logger.error("[HEALTHY_BREAKOUT][WS] websockets dependency unavailable")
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
                        "type": "candle.5m",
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
                        self._connected = True
                    self.logger.info(
                        f"[HEALTHY_BREAKOUT][WS] connected armed={len(tickers)}"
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
                        self._handle_message(json.loads(raw))
            except Exception as exc:
                with self._lock:
                    self._reconnects += 1
                self.logger.warning(
                    f"[HEALTHY_BREAKOUT][WS] reconnect: {type(exc).__name__}: {exc}"
                )
                await asyncio.to_thread(self._stop_event.wait, 1.0)
            finally:
                with self._lock:
                    self._connected = False
