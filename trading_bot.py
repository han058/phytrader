"""Order reconciliation against an injected simulator."""
from __future__ import annotations

import csv
from datetime import datetime
import logging
import time
from typing import Any, Dict, Optional, Tuple

import pandas as pd
from runtime_safety import is_non_live_trade_reason
from ticker_selector import _current_krw_tick_size


class TradingBot:
    _get_krw_tick_size = staticmethod(_current_krw_tick_size)

    def __init__(self, ticker, api, *, trade_log_path, permit=None):
        self.api = api
        self.ticker = ticker
        self.trade_log_path = trade_log_path
        self.buy_attempt_guard = permit
        self.pending_buy_order = None
        self.abort_buy = False
        self.logger = logging.getLogger(__name__)

    def _production_buy_preflight(self):
        # Only the local simulator implements this capability.
        return not self.abort_buy and getattr(self.api, "paper_only", False) is True and self.api.can_buy(self.ticker)

    def _authorize_buy_attempt(self):
        return self.buy_attempt_guard is not None and self.buy_attempt_guard()

    def _trade_mode(self):
        return "dry_run"

    def _append_trade_log(self, side: str, price: float, volume: float, profit_rate: float = 0.0, profit_amount: float = 0.0, reason: str = ""):
        try:
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            line = f"{ts},{self.ticker},{side},{price:.8f},{volume:.8f},{profit_rate:.4f},{profit_amount:.0f},{reason}\n"
            with self.trade_log_path.open("a", encoding="utf-8") as f:
                f.write(line)
        except Exception as e:
            self.logger.error(f"trade log 기록 실패: {e}")
