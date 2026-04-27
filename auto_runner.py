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
