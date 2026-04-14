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


def _safe_float(v: object, default: float = 0.0) -> float:
    try:
        return float(v)  # type: ignore[arg-type]
    except Exception:
        return default
