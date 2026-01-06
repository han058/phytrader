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

    def _wait_for_order_fill(self, order_uuid: str, max_wait_sec: int = 3) -> Tuple[bool, float]:
        """
        지정가 주문 체결 대기

        Returns:
            (체결 여부, 체결 수량)
        """
        if not order_uuid:
            return False, 0.0

        for wait_sec in range(max_wait_sec):
            time.sleep(1)
            order_status = self.api.get_order(order_uuid)

            if not order_status:
                continue

            state = order_status.get("state")
            executed_vol = float(order_status.get("executed_volume", 0))

            if state == "done" and executed_vol > 0:
                # 체결 완료
                return True, executed_vol
            elif state == "cancel":
                # 취소됨
                return False, 0.0
            elif state == "wait":
                # 아직 미체결
                continue

        # 타임아웃: 미체결 상태
        return False, 0.0
