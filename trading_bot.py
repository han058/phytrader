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
        if getattr(api, "paper_only", False) is not True:
            raise ValueError("Order reconciliation requires a paper-only adapter")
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

    def _estimate_market_buy_execution(
        self,
        order_amount_krw: float,
    ) -> Optional[Dict[str, float]]:
        """Snapshot the executable ask path for the complete planned order."""
        try:
            orderbook = self.api.get_orderbook(self.ticker)
        except Exception as exc:
            self.logger.warning(f"호가창 예상 체결가 조회 실패: {exc}")
            return None
        units = (orderbook or {}).get("orderbook_units") or []
        remaining = float(order_amount_krw or 0.0)
        if remaining <= 0.0 or not units:
            return None
        acquired_volume = 0.0
        spent = 0.0
        best_ask = 0.0
        best_bid = 0.0
        worst_ask = 0.0
        try:
            best_ask = float(units[0].get("ask_price") or 0.0)
            best_bid = float(units[0].get("bid_price") or 0.0)
        except (TypeError, ValueError):
            return None
        for unit in units:
            try:
                ask_price = float(unit.get("ask_price") or 0.0)
                ask_size = float(unit.get("ask_size") or 0.0)
            except (TypeError, ValueError):
                continue
            if ask_price <= 0.0 or ask_size <= 0.0:
                continue
            available_krw = ask_price * ask_size
            consume_krw = min(remaining, available_krw)
            acquired_volume += consume_krw / ask_price
            spent += consume_krw
            worst_ask = max(worst_ask, ask_price)
            remaining -= consume_krw
            if remaining <= 1.0:
                break
        if (
            remaining > 1.0
            or acquired_volume <= 0.0
            or best_ask <= 0.0
            or (best_bid > 0.0 and best_ask < best_bid)
        ):
            return None
        return {
            "vwap": spent / acquired_volume,
            "timestamp_ms": float((orderbook or {}).get("timestamp") or 0.0),
            "best_ask": best_ask,
            "best_bid": best_bid,
            "worst_ask": worst_ask,
            "spread_pct": (
                (best_ask / best_bid - 1.0) * 100.0
                if best_bid > 0.0
                else float("inf")
            ),
        }

    def _estimate_market_buy_vwap(self, order_amount_krw: float) -> Optional[float]:
        """Estimate the executable market-buy VWAP from the current ask book."""
        execution = self._estimate_market_buy_execution(order_amount_krw)
        return float(execution["vwap"]) if execution is not None else None

    def _estimate_market_sell_vwap(
        self,
        sell_volume: float,
        *,
        orderbook: Optional[Dict[str, Any]] = None,
    ) -> Optional[float]:
        """Estimate the executable market-sell VWAP from the current bid book."""
        if orderbook is None:
            try:
                orderbook = self.api.get_orderbook(self.ticker)
            except Exception as exc:
                self.logger.warning(f"호가창 예상 매도 체결가 조회 실패: {exc}")
                return None
        units = (orderbook or {}).get("orderbook_units") or []
        remaining = float(sell_volume or 0.0)
        if remaining <= 0.0 or not units:
            return None
        sold_volume = 0.0
        proceeds = 0.0
        for unit in units:
            try:
                bid_price = float(unit.get("bid_price") or 0.0)
                bid_size = float(unit.get("bid_size") or 0.0)
            except (TypeError, ValueError):
                continue
            if bid_price <= 0.0 or bid_size <= 0.0:
                continue
            consume_volume = min(remaining, bid_size)
            sold_volume += consume_volume
            proceeds += bid_price * consume_volume
            remaining -= consume_volume
            if remaining <= 1e-12:
                break
        if remaining > 1e-12 or sold_volume <= 0.0:
            return None
        return proceeds / sold_volume

    def _cancel_pending_buy_order(self, reason: str) -> bool:
        pending = dict(self.pending_buy_order or {})
        uuid = pending.get("uuid")
        if not uuid:
            self.logger.critical(f"미체결 매수 주문 UUID 없음 → 취소 확인 불가({reason})")
            return False
        if str(pending.get("terminal_state") or "") in {"cancel", "done"}:
            self.logger.info(
                f"이미 종료된 부분체결 매수 주문 → 재취소 생략: uuid={uuid}"
            )
            return False

        def is_confirmed_unfilled_cancel(order: Any) -> bool:
            if not isinstance(order, dict) or str(order.get("state") or "") != "cancel":
                return False
            # A sparse cancel response cannot prove that no partial execution
            # occurred. Keep tracking the order instead of risking a duplicate buy.
            required_fields = {"executed_volume", "trades_count", "paid_fee"}
            if not required_fields.issubset(order):
                return False
            return (
                float(order.get("executed_volume", 0) or 0) <= 0
                and int(order.get("trades_count", 0) or 0) <= 0
                and float(order.get("executed_funds", 0) or 0) <= 0
                and float(order.get("paid_fee", 0) or 0) <= 0
            )

        try:
            result = self.api.cancel_order(uuid)
            self.logger.info(f"미체결 매수 주문 취소({reason}): uuid={uuid}, result={result}")
            if is_confirmed_unfilled_cancel(result):
                self._clear_pending_buy_order()
                return True

            # Upbit returns a canceled_order error when cancellation already
            # completed. Reconcile by UUID instead of retrying cancel forever.
            order_status = self.api.get_order(uuid)
            if is_confirmed_unfilled_cancel(order_status):
                self.logger.info(f"이미 취소된 미체결 매수 주문 확인: uuid={uuid}")
                self._clear_pending_buy_order()
                return True

            status_order = order_status if isinstance(order_status, dict) else {}
            result_order = result if isinstance(result, dict) else {}
            terminal_order = (
                status_order if status_order.get("state") else result_order
            )
            state = str(terminal_order.get("state") or "")
            executed_volume = float(terminal_order.get("executed_volume", 0) or 0)
            has_execution = self._order_has_execution(terminal_order)
            if state in {"cancel", "done"} and has_execution:
                if self.pending_buy_order is not None:
                    self.pending_buy_order["terminal_state"] = state
                self.logger.info(
                    f"부분체결 매수 주문 종료 확인: uuid={uuid}, "
                    f"state={state}, executed={executed_volume:.8f}; 잔고 반영 대기"
                )
                return False
            self.logger.critical(
                f"매수 주문 취소가 미체결로 확정되지 않음: uuid={uuid}, "
                f"state={state}, executed={executed_volume:.8f}"
            )
            return False
        except Exception as e:
            self.logger.warning(f"미체결 매수 주문 취소 실패({reason}): uuid={uuid}, err={e}")
            return False

    @staticmethod
    def _order_float_matches(actual: Any, expected: Optional[float], tolerance: float = 0.000001) -> bool:
        if expected is None:
            return True
        try:
            actual_f = float(actual or 0.0)
            expected_f = float(expected)
        except Exception:
            return False
        if expected_f == 0:
            return actual_f == 0
        return abs(actual_f - expected_f) <= abs(expected_f) * tolerance

    def _find_recent_matching_order(
        self,
        *,
        side: str,
        ord_type: str,
        price: Optional[float] = None,
        volume: Optional[float] = None,
        max_age_sec: int = 180,
        created_after_ts: Optional[float] = None,
    ) -> Optional[dict]:
        """Recover an order whose placement response may have been lost."""
        cutoff = time.time() - max(1, int(max_age_sec))
        if created_after_ts is not None:
            cutoff = max(cutoff, float(created_after_ts))
        for state in ("wait", "done", "cancel"):
            orders = self.api.get_orders(self.ticker, state=state)
            for order in orders or []:
                if str(order.get("side") or "") != side:
                    continue
                if str(order.get("ord_type") or "") != ord_type:
                    continue
                created_raw = str(order.get("created_at") or "")
                try:
                    created_ts = datetime.fromisoformat(created_raw.replace("Z", "+00:00")).timestamp()
                except Exception:
                    continue
                if created_ts < cutoff:
                    continue
                if not self._order_float_matches(order.get("price"), price):
                    continue
                if not self._order_float_matches(order.get("volume"), volume):
                    continue
                self.logger.critical(
                    f"주문 응답 유실 후보 복구: uuid={order.get('uuid')}, "
                    f"side={side}, ord_type={ord_type}, state={state}"
                )
                return order
        return None

    def _acknowledge_buy_attempt(self, order):
        if getattr(getattr(self, "config", None), "dry_run", False):
            return
        guard = getattr(self, "buy_attempt_guard", None)
        if guard is not None and hasattr(guard, "acknowledge"):
            try:
                guard.acknowledge(order)
            except Exception as exc:
                # Submission was already durably recorded. Never lose an actual
                # order/position merely because the acknowledgement write failed.
                self.logger.critical("Order acknowledgement persistence failed: %s", exc)

    def _submit_market_buy_once(self, amount: float) -> Optional[dict]:
        # The earlier strategy preflight can precede several data/balance calls.
        # Re-check here so the warning flag and live switch are fresh at submit time.
        if not self._production_buy_preflight():
            return None
        if not self._authorize_buy_attempt():
            return None
        submitted_at = time.time()
        order = self.api.buy_market_order(self.ticker, amount)
        if isinstance(order, dict) and order.get("uuid"):
            self._acknowledge_buy_attempt(order)
            return order
        if order:
            self.logger.critical(f"시장가 매수 응답에 UUID 없음: {order}")
        time.sleep(1)
        order = self._find_recent_matching_order(
            side="bid",
            ord_type="price",
            price=amount,
            created_after_ts=submitted_at - 5,
        )
        if isinstance(order, dict) and order.get("uuid"):
            self._acknowledge_buy_attempt(order)
            return order
        self.abort_buy = True
        self.logger.critical("시장가 매수 결과 불명확 → 동일 봇의 재주문 차단")
        return None

    def _submit_limit_buy_once(self, price: float, volume: float) -> Optional[dict]:
        if not self._production_buy_preflight():
            return None
        if not self._authorize_buy_attempt():
            return None
        submitted_at = time.time()
        order = self.api.buy_limit_order(self.ticker, price, volume)
        if isinstance(order, dict) and order.get("uuid"):
            self._acknowledge_buy_attempt(order)
            return order
        if order:
            self.logger.critical(f"지정가 매수 응답에 UUID 없음: {order}")
        time.sleep(1)
        order = self._find_recent_matching_order(
            side="bid",
            ord_type="limit",
            price=price,
            volume=volume,
            created_after_ts=submitted_at - 5,
        )
        if isinstance(order, dict) and order.get("uuid"):
            self._acknowledge_buy_attempt(order)
            return order
        self.abort_buy = True
        self.logger.critical("지정가 매수 결과 불명확 → 동일 봇의 재주문 차단")
        return None

    def _submit_market_sell_once(self, volume: float) -> Optional[dict]:
        submitted_at = time.time()
        order = self.api.sell_market_order(self.ticker, volume)
        if order:
            return order
        time.sleep(1)
        order = self._find_recent_matching_order(
            side="ask",
            ord_type="market",
            volume=volume,
            created_after_ts=submitted_at - 5,
        )
        if order:
            return order
        self.logger.critical("시장가 매도 결과 불명확 → 주문 재전송 대신 다음 잔고 리컨실 대기")
        return None

    def _submit_limit_sell_once(self, price: float, volume: float) -> Optional[dict]:
        submitted_at = time.time()
        order = self.api.sell_limit_order(self.ticker, volume, price)
        if order:
            return order
        time.sleep(1)
        return self._find_recent_matching_order(
            side="ask",
            ord_type="limit",
            price=price,
            volume=volume,
            created_after_ts=submitted_at - 5,
        )

    def _append_trade_log(self, side: str, price: float, volume: float, profit_rate: float = 0.0, profit_amount: float = 0.0, reason: str = ""):
        try:
            if "mode=" not in reason:
                reason = f"{reason},mode={self._trade_mode()}" if reason else f"mode={self._trade_mode()}"
            ts = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
            line = f"{ts},{self.ticker},{side},{price:.8f},{volume:.8f},{profit_rate:.4f},{profit_amount:.0f},{reason}\n"
            with self.trade_log_path.open("a", encoding="utf-8") as f:
                f.write(line)

        except Exception as e:
            self.logger.error(f"trade log 기록 실패: {e}")

    def _json_safe(self, value):
        if isinstance(value, (datetime, pd.Timestamp)):
            return value.isoformat()
        if isinstance(value, dict):
            return {str(k): self._json_safe(v) for k, v in value.items()}
        if isinstance(value, (list, tuple)):
            return [self._json_safe(v) for v in value]
        if isinstance(value, (float, int, str, bool)) or value is None:
            return value
        try:
            if pd.isna(value):
                return None
        except Exception:
            pass
        try:
            return float(value)
        except Exception:
            return str(value)

    def _clear_pending_buy_order(self):
        self.pending_buy_order = None

    @staticmethod
    def _order_has_execution(order: Any) -> bool:
        if not isinstance(order, dict):
            return False
        return (
            float(order.get("executed_volume", 0) or 0) > 0
            or int(order.get("trades_count", 0) or 0) > 0
            or float(order.get("executed_funds", 0) or 0) > 0
            or float(order.get("paid_fee", 0) or 0) > 0
        )

    @classmethod
    def _pending_buy_holdings_match_execution(
        cls,
        pending_buy: dict,
        order_status: Any,
        actual_avg_price: float,
        actual_balance: float,
    ) -> bool:
        """Accept holdings only when they can be attributed to this buy order."""
        actual_avg_price = float(actual_avg_price or 0.0)
        actual_balance = float(actual_balance or 0.0)
        prev_volume = float(pending_buy.get("prev_volume") or 0.0)
        added_volume = actual_balance - prev_volume
        if actual_avg_price <= 0.0 or added_volume <= 0.0:
            return False
        if not cls._order_has_execution(order_status):
            return False

        executed_volume = float((order_status or {}).get("executed_volume", 0) or 0)
        if executed_volume > 0.0:
            # Balances and order status can arrive in separate API snapshots.  Wait
            # until virtually all reported execution is visible instead of turning
            # an old dust balance into a new position.
            tolerance = max(executed_volume * 0.005, 1e-12)
            return added_volume + tolerance >= executed_volume

        executed_funds = float((order_status or {}).get("executed_funds", 0) or 0)
        if executed_funds > 0.0:
            added_funds = actual_avg_price * added_volume
            tolerance = max(executed_funds * 0.05, 1.0)
            return added_funds + tolerance >= executed_funds

        # A trade count without volume/funds is still execution evidence, but a
        # microscopic pre-existing balance is not.  One won of added value is
        # enough to keep any genuine partial fill under management.
        return (
            int((order_status or {}).get("trades_count", 0) or 0) > 0
            and actual_avg_price * added_volume >= 1.0
        )

    def _cancel_residual_limit_buy_after_fill(self, pending_buy: dict) -> bool:
        """Confirm that no residual bid can fill after a position is registered."""
        if pending_buy.get("order_type") != "limit":
            return True
        terminal_state = str(pending_buy.get("terminal_state") or "")
        if terminal_state in {"cancel", "done"}:
            return True
        uuid = pending_buy.get("uuid")
        if not uuid:
            self.logger.critical("체결된 지정가 매수 UUID 없음 → 잔여 주문 확인 불가")
            return False
        try:
            order_status = self.api.get_order(uuid)
            state = str((order_status or {}).get("state") or "")
            if state == "wait":
                cancel_result = self.api.cancel_order(uuid)
                cancel_state = str((cancel_result or {}).get("state") or "")
                if cancel_state in {"cancel", "done"}:
                    state = cancel_state
                else:
                    order_status = self.api.get_order(uuid)
                    state = str((order_status or {}).get("state") or "")
            if state not in {"cancel", "done"}:
                self.logger.critical(
                    f"부분체결 후 잔여 지정가 매수 종료 미확정: uuid={uuid}, state={state}"
                )
                return False
            self.logger.info(
                f"부분/전체 체결 후 잔여 지정가 매수 종료 확인: uuid={uuid}, state={state}"
            )
            return True
        except Exception as exc:
            self.logger.warning(f"잔여 지정가 매수 종료 확인 실패: uuid={uuid}, err={exc}")
            return False

    @staticmethod
    def _empty_resume_state() -> dict:
        return {
            "entry_time": None,
            "extra_buy_count": 0,
            "partial_taken": False,
            "partial_fill_price": None,
            "partial_sell_price": None,
            "signal_policy_reason": None,
            "signal_entry_guard": None,
            "dynamic_stop_loss_pct": None,
            "dynamic_target_profit_pct": None,
            "pivot_low": None,
            "entry_type": None,
            "signal_reference_close": None,
            "logged_avg_price": None,
            "logged_remaining_volume": None,
        }

    def _get_resume_state_from_trade_log(self) -> dict:
        """
        현재 미청산 구간(마지막 SELL 이후)의 상태를 복구한다.
        - 부분청산 여부/가격
        - 추가매수 횟수
        - 진입 시각
        - 브레이크아웃 정책 메타(policy, sl)
        """
        state = self._empty_resume_state()
        if not self.trade_log_path.exists():
            return state

        open_cycle_rows = []
        try:
            with self.trade_log_path.open("r", encoding="utf-8") as f:
                reader = csv.reader(f)
                for row in reader:
                    if len(row) < 8:
                        continue
                    if row[1] != self.ticker:
                        continue
                    reason = ",".join(row[7:]).strip() if len(row) > 7 else ""
                    if is_non_live_trade_reason(reason):
                        continue
                    side = row[2].strip().upper()
                    if side == "SELL":
                        open_cycle_rows = []
                        continue
                    ts_raw = row[0].strip()
                    price_raw = row[3].strip()
                    vol_raw = row[4].strip()
                    try:
                        ts = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S")
                    except Exception:
                        ts = None
                    try:
                        price = float(price_raw or 0.0)
                    except Exception:
                        price = 0.0
                    try:
                        volume = float(vol_raw or 0.0)
                    except Exception:
                        volume = 0.0
                    open_cycle_rows.append(
                        {
                            "side": side,
                            "ts": ts,
                            "price": price,
                            "volume": volume,
                            "reason": reason,
                        }
                    )
        except Exception as e:
            self.logger.warning(f"resume 상태 복구 실패(trade log 파싱): {e}")
            return state

        if not open_cycle_rows:
            return state

        # SELL 누락 등으로 오래된 BUY가 남아 있어도, 마지막 신규 BUY는 새 포지션
        # 경계로 취급한다. avg_down만 같은 포지션의 증분으로 이어 붙인다.
        base_buy_indices = [
            i
            for i, row in enumerate(open_cycle_rows)
            if row["side"] == "BUY" and "avg_down" not in str(row["reason"] or "")
        ]
        cycle_start = base_buy_indices[-1] if base_buy_indices else 0
        position_cycle_rows = open_cycle_rows[cycle_start:]
        buy_rows = [r for r in position_cycle_rows if r["side"] == "BUY"]
        if buy_rows:
            state["entry_time"] = buy_rows[0]["ts"]
            state["extra_buy_count"] = sum(
                1 for row in buy_rows if "avg_down" in str(row["reason"] or "")
            )
            # 일반 BUY는 체결 후 전체 보유 스냅샷이고 avg_down BUY는 증분이다.
            # 두 형식을 순서대로 재생해 현재 로그상 평단과 잔량을 계산한다.
            logged_cost = 0.0
            logged_volume = 0.0
            for row in position_cycle_rows:
                row_price = max(0.0, float(row["price"] or 0.0))
                row_volume = max(0.0, float(row["volume"] or 0.0))
                if row["side"] == "BUY":
                    if "avg_down" in str(row["reason"] or "") and logged_volume > 0.0:
                        logged_cost += row_price * row_volume
                        logged_volume += row_volume
                    else:
                        logged_cost = row_price * row_volume
                        logged_volume = row_volume
                elif row["side"] == "PARTIAL_SELL" and logged_volume > 0.0:
                    logged_avg = logged_cost / logged_volume
                    logged_volume = max(0.0, logged_volume - row_volume)
                    logged_cost = logged_avg * logged_volume
            state["logged_avg_price"] = (
                logged_cost / logged_volume if logged_volume > 0.0 else None
            )
            state["logged_remaining_volume"] = logged_volume or None
            reason = buy_rows[0]["reason"] or ""
            if "policy=" in reason:
                state["signal_policy_reason"] = reason.split("policy=", 1)[1].split(",", 1)[0].strip()
            if "guard=" in reason:
                state["signal_entry_guard"] = reason.split("guard=", 1)[1].split(",", 1)[0].strip()
            if "sl=" in reason:
                try:
                    sl_token = reason.split("sl=", 1)[1].split("%", 1)[0]
                    state["dynamic_stop_loss_pct"] = float(sl_token.strip())
                except Exception:
                    pass
            if "tp=" in reason:
                try:
                    tp_token = reason.split("tp=", 1)[1].split("%", 1)[0]
                    state["dynamic_target_profit_pct"] = float(tp_token.strip())
                except Exception:
                    pass
            if "struct_stop=" in reason:
                try:
                    stop_token = reason.split("struct_stop=", 1)[1].split(",", 1)[0]
                    state["pivot_low"] = float(stop_token.strip())
                except Exception:
                    pass
            if "entry_type=" in reason:
                state["entry_type"] = reason.split("entry_type=", 1)[1].split(",", 1)[0].strip()
            if "signal_close=" in reason:
                try:
                    signal_token = reason.split("signal_close=", 1)[1].split(",", 1)[0]
                    state["signal_reference_close"] = float(signal_token.strip())
                except Exception:
                    pass

        partial_rows = [r for r in position_cycle_rows if r["side"] == "PARTIAL_SELL"]
        if partial_rows:
            state["partial_taken"] = True
            state["partial_fill_price"] = partial_rows[-1]["price"]
        return state

    def _resume_state_matches_holding(
        self,
        resume_state: Dict[str, Any],
        avg_price: float,
        volume: float,
    ) -> Tuple[bool, str]:
        """Require the logged open cycle to identify the same actual holding."""
        if resume_state.get("entry_time") is None:
            return False, "open_live_buy_missing"

        logged_avg = float(resume_state.get("logged_avg_price") or 0.0)
        logged_volume = float(resume_state.get("logged_remaining_volume") or 0.0)
        if logged_avg <= 0.0 or logged_volume <= 0.0:
            return False, "logged_holding_snapshot_missing"

        actual_avg = float(avg_price)
        actual_volume = float(volume)
        price_tick = self._get_krw_tick_size(max(actual_avg, logged_avg))
        price_tolerance = max(float(price_tick), actual_avg * 0.001)
        volume_tolerance = max(1e-8, actual_volume * 0.001)
        price_diff = abs(actual_avg - logged_avg)
        volume_diff = abs(actual_volume - logged_volume)

        if price_diff > price_tolerance:
            return False, (
                f"avg_mismatch(actual={actual_avg:.8f}, logged={logged_avg:.8f}, "
                f"tol={price_tolerance:.8f})"
            )
        if volume_diff > volume_tolerance:
            return False, (
                f"volume_mismatch(actual={actual_volume:.8f}, logged={logged_volume:.8f}, "
                f"tol={volume_tolerance:.8f})"
            )
        return True, "holding_snapshot_match"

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
