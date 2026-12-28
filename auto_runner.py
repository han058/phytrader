"""Nonblocking scan primitives and trading-session accounting."""
from __future__ import annotations

from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timedelta
import json
from pathlib import Path
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd
from runtime_safety import is_non_live_trade_reason as _is_non_live_trade_reason

SIGNAL_RESEARCH_LOG = Path("observations.jsonl")
EXECUTION_DECISION_LOG = Path("decisions.jsonl")
TRADE_RESULTS_LOG = Path("trade_results.log")


def _append_signal_research_events(events: List[dict], logger) -> None:
    """스캔 시점 feature 스냅샷을 JSONL로 저장한다."""
    if not events:
        return
    try:
        scan_ts = datetime.now().isoformat(timespec="seconds")
        with SIGNAL_RESEARCH_LOG.open("a", encoding="utf-8") as f:
            for ev in events:
                payload = dict(ev)
                payload.setdefault("scan_time", scan_ts)
                f.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
        logger.info(f"[RESEARCH] signal observations 기록 {len(events)}건 → {SIGNAL_RESEARCH_LOG.name}")
    except Exception as e:
        logger.warning(f"[RESEARCH] signal observations 기록 실패: {e}")


def _append_execution_decision(
        ticker: str,
        entry_type: str,
        decision: str,
        reason: str,
        logger,
        **details,
) -> None:
    """최종 실거래 의사결정을 JSONL로 저장한다."""
    try:
        payload = {
            "ts": datetime.now().isoformat(timespec="seconds"),
            "ticker": ticker,
            "entry_type": entry_type,
            "decision": decision,
            "reason": reason,
            "details": details,
        }
        with EXECUTION_DECISION_LOG.open("a", encoding="utf-8") as f:
            f.write(json.dumps(payload, ensure_ascii=False, default=str) + "\n")
    except Exception as e:
        logger.warning(f"[RESEARCH] execution decision 기록 실패: {e}")


def _optional_float(value: Any) -> Optional[float]:
    try:
        if value is None:
            return None
        return float(value)
    except Exception:
        return None


def _success_only_cache(
    fetcher: Callable[[str], Optional[pd.DataFrame]],
) -> Callable[[str], Optional[pd.DataFrame]]:
    """Share successful candle reads while allowing transient failures to retry."""
    cache: Dict[str, Optional[pd.DataFrame]] = {}

    def fetch(ticker: str) -> Optional[pd.DataFrame]:
        key = str(ticker)
        if cache.get(key) is None:
            cache[key] = fetcher(key)
        return cache.get(key)

    return fetch


class _BackgroundFullScan:
    """Keep the slow full-market scan from blocking minute-close strategies."""

    def __init__(
        self,
        executor: ThreadPoolExecutor,
        scan_callable: Callable[..., Tuple[List[Tuple[str, str, str, float]], Dict[str, Any]]],
    ) -> None:
        self._executor = executor
        self._scan_callable = scan_callable
        self._future: Optional[Future] = None
        self._scan_clock: Optional[datetime] = None
        self._scan_bucket: Optional[datetime] = None

    @property
    def pending(self) -> bool:
        return self._future is not None

    def submit(self, scan_clock: datetime, **kwargs: Any) -> bool:
        if self._future is not None:
            return False
        self._scan_clock = scan_clock
        self._scan_bucket = scan_clock.replace(second=0, microsecond=0)
        self._future = self._executor.submit(self._scan_callable, **kwargs)
        return True

    def take_ready(
        self,
    ) -> Optional[
        Tuple[
            datetime,
            datetime,
            Tuple[List[Tuple[str, str, str, float]], Dict[str, Any]],
        ]
    ]:
        future = self._future
        if future is None or not future.done():
            return None
        scan_clock = self._scan_clock
        scan_bucket = self._scan_bucket
        self._future = None
        self._scan_clock = None
        self._scan_bucket = None
        if scan_clock is None or scan_bucket is None:
            raise RuntimeError("background full scan metadata missing")
        return scan_bucket, scan_clock, future.result()


def _stream_delivery_changed(
    before: Dict[str, Any],
    after: Dict[str, Any],
) -> bool:
    """Return whether candle delivery was interrupted during a live scan.

    A subscription generation change is intentional and the stream preserves
    history for tickers that remain subscribed.  Treating it as a delivery gap
    erased every warm cache and could hide the only actionable M1 candle.
    """
    return bool(
        not bool(before.get("connected"))
        or not bool(after.get("connected"))
        or int(after.get("reconnects") or 0) != int(before.get("reconnects") or 0)
    )


def _compact_reason_counts(
    reasons: Optional[Dict[str, Any]],
    *,
    limit: int = 2,
    exclude: Optional[set] = None,
) -> str:
    excluded = set(exclude or ())
    rows = []
    for reason, raw_count in (reasons or {}).items():
        if reason in excluded:
            continue
        try:
            count = int(raw_count or 0)
        except (TypeError, ValueError):
            continue
        if count > 0:
            rows.append((count, str(reason)))
    rows.sort(key=lambda item: (-item[0], item[1]))
    if not rows:
        return "없음"
    return ",".join(f"{reason}:{count}" for count, reason in rows[: max(1, int(limit))])


def _trading_day_kst() -> str:
    """현재 거래일(09:00 KST ~ 다음날 08:59:59 KST 기준) ISO 날짜 문자열."""
    if ZoneInfo is not None:
        now_kst = datetime.now(tz=ZoneInfo("Asia/Seoul"))
    else:
        now_kst = datetime.now()
    # 09:00 이전이면 전날 거래일
    return (now_kst - timedelta(hours=9)).date().isoformat()


def _trading_day_bounds_kst(trading_day: str) -> tuple[datetime, datetime]:
    """거래일의 [09:00 KST, 다음날 09:00 KST) 범위."""
    if ZoneInfo is not None:
        day_start = datetime.fromisoformat(trading_day + "T09:00:00").replace(
            tzinfo=ZoneInfo("Asia/Seoul")
        )
    else:
        day_start = datetime.fromisoformat(trading_day + "T09:00:00")
    return day_start, day_start + timedelta(days=1)


def _sum_realized_profit_krw_on_date(target_date) -> float:
    """trade_results.log에서 target_date(KST 날짜)의 SELL+PARTIAL_SELL 실현손익(KRW) 합계."""
    total = 0.0
    if not TRADE_RESULTS_LOG.exists():
        return total
    try:
        date_str = target_date.strftime("%Y-%m-%d")
        with open(TRADE_RESULTS_LOG, 'r', encoding='utf-8', errors='ignore') as f:
            for ln in f:
                if not ln.startswith(date_str):
                    continue
                parts = ln.strip().split(",")
                # [time, ticker, side, price, vol, pnl_pct, pnl_krw, reason]
                if len(parts) < 8:
                    continue
                side = parts[2]
                if side not in ("SELL", "PARTIAL_SELL"):
                    continue
                reason = ",".join(parts[7:]) if len(parts) > 7 else ""
                if _is_non_live_trade_reason(reason):
                    continue
                try:
                    total += float(parts[6])
                except Exception:
                    continue
    except Exception:
        return total
    return total


def _safe_float(v: object, default: float = 0.0) -> float:
    try:
        return float(v)  # type: ignore[arg-type]
    except Exception:
        return default


def demo_candles() -> pd.DataFrame:
    """Synthetic trades with a missing interval, a reversal and an open position."""
    close = [100, 99, 98, 100, 101, 108, 107, 104, 98, 103, 99, 97, 98, 102, 103]
    frame = pd.DataFrame(
        {"close": close, "volume": 1.0, "warning": False},
        index=pd.date_range("2024-01-02 09:00", periods=len(close), freq="5min"),
    )
    frame["open"] = frame["close"].shift(fill_value=close[0])
    frame["high"] = frame[["open", "close"]].max(axis=1)
    frame["low"] = frame[["open", "close"]].min(axis=1)
    return frame.drop(frame.index[4])


def main() -> None:
    from backtest import print_results, run_backtest
    from strategy import TradingStrategy

    print("OFFLINE | KRW-DEMO | synthetic candles | example EMA policy")
    trades, stats, position = run_backtest(
        demo_candles(), ticker="KRW-DEMO", strategy=TradingStrategy(ma_window=3),
        fee_rate=0.0005, slippage=0.001,
    )
    print_results(trades, stats)
    print(f"Open positions excluded from results: {int(position is not None)}")


if __name__ == "__main__":
    main()
