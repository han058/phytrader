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


class TickerLoggerAdapter(logging.LoggerAdapter):
    """로거에 [ticker] 프리픽스를 자동으로 추가하는 어댑터"""
    def process(self, msg, kwargs):
        return f"[{self.extra['ticker']}] {msg}", kwargs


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

    def _clear_pending_buy_order(self):
        self.pending_buy_order = None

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

    def _get_actual_holding_info(self, current_price_override: Optional[float] = None) -> Optional[Tuple[float, float, float]]:
        """
        실제 API로 보유 종목 정보 조회 (평균 매수가, 보유 수량, 실제 수익률)
        수수료 0.05% 반영된 실질 수익률 반환

        Returns:
            (평균 매수가, 보유 수량, 실질 수익률) 또는 None
        """
        # 수수료율 0.05% (매수/매도 각각)
        FEE_RATE = 0.0005

        # 보유 종목 조회
        balances = self.api.get_balances()
        if balances is None:
            return None

        # 티커에서 통화 추출 (예: KRW-BTC -> BTC)
        currency = self.ticker.split("-")[1]

        # 해당 통화 보유 정보 찾기
        for balance in balances:
            if balance.get("currency") != currency:
                continue
            # Upbit: balance(가용) + locked(주문에 묶인 수량)
            actual_balance = float(balance.get("balance", 0) or 0)
            locked = float(balance.get("locked", 0) or 0)
            total_balance = actual_balance + locked
            if total_balance == 0:
                # "해당 통화가 존재하지만 보유수량 0" 상태를 구분하기 위해 tuple을 반환
                return None, 0.0, None

            avg_buy_price_str = balance.get("avg_buy_price", "0")
            actual_avg_price = float(avg_buy_price_str) if avg_buy_price_str and avg_buy_price_str != "0" else None

            if actual_avg_price and actual_avg_price > 0:
                # 현재가 조회
                current_price = current_price_override if current_price_override is not None else self.api.get_current_price(self.ticker)
                if current_price:
                    # 수수료 반영한 실질 수익률 계산
                    net_buy_price = actual_avg_price * (1 + FEE_RATE)   # 매수 시 수수료 포함
                    net_sell_price = current_price * (1 - FEE_RATE)     # 매도 시 수수료 차감
                    actual_profit_rate = ((net_sell_price - net_buy_price) / net_buy_price) * 100
                    # 보유수량은 total 기준으로 반환 (가용+locked)
                    return actual_avg_price, total_balance, actual_profit_rate

            # 평균 매수가가 없거나 현재가 조회 실패 시에도 수량은 반환
            return actual_avg_price, total_balance, None

        # 해당 통화가 잔고 목록에 없으면 보유 없음으로 간주
        return None, 0.0, None
