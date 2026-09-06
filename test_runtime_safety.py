from datetime import datetime, timedelta
from pathlib import Path
import tempfile
import unittest

from trading_bot import TradingBot
from upbit_api import UpbitAPI
from runtime_safety import (
    get_trading_switch_status, get_trading_day_realized_profit_status,
    trade_log_path_for_mode, is_non_live_trade_reason,
    REAL_TRADE_RESULTS_LOG, DRY_RUN_TRADE_RESULTS_LOG,
)


class _SilentLogger:
    def __getattr__(self, _name):
        return lambda *_args, **_kwargs: None


class RuntimeSafetyTests(unittest.TestCase):


    def test_trading_switch_is_fail_closed(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "switch.txt"
            self.assertEqual(get_trading_switch_status(path), (False, "switch_missing"))
            path.write_text("invalid", encoding="utf-8")
            enabled, reason = get_trading_switch_status(path)
            self.assertFalse(enabled)
            self.assertTrue(reason.startswith("switch_invalid:"))
            path.write_text("on", encoding="utf-8")
            self.assertEqual(get_trading_switch_status(path), (True, "switch_on"))

    def test_trade_logs_are_split_between_live_and_dry_run(self):
        self.assertEqual(
            trade_log_path_for_mode(dry_run=False),
            REAL_TRADE_RESULTS_LOG,
        )
        self.assertEqual(
            trade_log_path_for_mode(dry_run=True),
            DRY_RUN_TRADE_RESULTS_LOG,
        )

    def test_daily_realized_profit_uses_live_rows_in_kst_trading_day(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trades.log"
            path.write_text(
                "2026-07-10 08:59:59,KRW-A,SELL,100,1,-1,-10000,sl,mode=live\n"
                "2026-07-10 09:10:00,KRW-A,SELL,100,1,-4,-40000,sl,mode=live\n"
                "2026-07-10 09:20:00,KRW-B,SELL,100,1,-9,-90000,sl,mode=shadow\n",
                encoding="utf-8",
            )
            now = datetime.fromisoformat("2026-07-10T10:00:00+09:00")
            realized, ready, reason = get_trading_day_realized_profit_status(path=path, now=now)
            self.assertTrue(ready, reason)
            self.assertEqual(realized, -40_000.0)

    def test_current_prices_use_one_public_request_for_all_holdings(self):
        calls = []
        api = UpbitAPI.__new__(UpbitAPI)
        api.logger = _SilentLogger()
        api._rate_limit = lambda name: calls.append(("rate", name))

        def retry_call(_func, markets):
            calls.append(("request", list(markets)))
            return {"KRW-BTC": 100.0, "KRW-ETH": 50.0}

        api._retry_call = retry_call
        prices = api.get_current_prices(["KRW-BTC", "KRW-ETH", "KRW-BTC"])

        self.assertEqual(prices, {"KRW-BTC": 100.0, "KRW-ETH": 50.0})
        self.assertEqual(calls.count(("rate", "get_current_prices")), 1)
        self.assertEqual(
            [item for item in calls if item[0] == "request"],
            [("request", ["KRW-BTC", "KRW-ETH"])],
        )

    def test_submit_wrapper_rechecks_preflight_before_order(self):
        calls = {"count": 0}

        class _FakeApi:
            def buy_market_order(self, _ticker, _amount):
                calls["count"] += 1
                return {"uuid": "must-not-submit"}

        bot = TradingBot.__new__(TradingBot)
        bot.ticker = "KRW-TEST"
        bot.api = _FakeApi()
        bot._production_buy_preflight = lambda: False
        self.assertIsNone(bot._submit_market_buy_once(10_000))
        self.assertEqual(calls["count"], 0)

    def test_recent_order_recovery_matches_exact_side_and_shape(self):
        order = {
            "uuid": "test-uuid",
            "side": "bid",
            "ord_type": "price",
            "price": "10000",
            "volume": None,
            "created_at": datetime.now().astimezone().isoformat(),
        }

        class _FakeApi:
            def get_orders(self, _ticker, state="wait"):
                return [order] if state == "done" else []

        bot = TradingBot.__new__(TradingBot)
        bot.ticker = "KRW-TEST"
        bot.api = _FakeApi()
        bot.logger = _SilentLogger()
        found = bot._find_recent_matching_order(side="bid", ord_type="price", price=10_000)
        self.assertEqual(found, order)

    def test_order_recovery_rejects_order_created_before_submission(self):
        order = {
            "uuid": "old-uuid",
            "side": "bid",
            "ord_type": "price",
            "price": "10000",
            "volume": None,
            "created_at": (datetime.now().astimezone() - timedelta(seconds=30)).isoformat(),
        }

        class _FakeApi:
            def get_orders(self, _ticker, state="wait"):
                return [order] if state == "done" else []

        bot = TradingBot.__new__(TradingBot)
        bot.ticker = "KRW-TEST"
        bot.api = _FakeApi()
        bot.logger = _SilentLogger()
        found = bot._find_recent_matching_order(
            side="bid",
            ord_type="price",
            price=10_000,
            created_after_ts=datetime.now().timestamp() - 5,
        )
        self.assertIsNone(found)

    def test_pending_buy_is_not_forgotten_when_cancel_is_unconfirmed(self):
        class _FakeApi:
            def cancel_order(self, _uuid):
                return None

        bot = TradingBot.__new__(TradingBot)
        bot.pending_buy_order = {"uuid": "pending-uuid", "order_type": "limit"}
        bot.api = _FakeApi()
        bot.logger = _SilentLogger()
        self.assertFalse(bot._cancel_pending_buy_order("test"))
        self.assertIsNotNone(bot.pending_buy_order)

    def test_pending_buy_already_cancelled_is_reconciled_without_repeat(self):
        class _FakeApi:
            def __init__(self):
                self.cancel_calls = 0
                self.get_calls = 0

            def cancel_order(self, _uuid):
                self.cancel_calls += 1
                return {
                    "error": {
                        "name": "canceled_order",
                        "message": "이미 취소된 주문입니다.",
                    }
                }

            def get_order(self, _uuid):
                self.get_calls += 1
                return {
                    "state": "cancel",
                    "executed_volume": "0",
                    "trades_count": 0,
                    "executed_funds": "0",
                    "paid_fee": "0",
                }

        bot = TradingBot.__new__(TradingBot)
        bot.pending_buy_order = {"uuid": "pending-uuid", "order_type": "limit"}
        bot.api = _FakeApi()
        bot.logger = _SilentLogger()

        self.assertTrue(bot._cancel_pending_buy_order("test"))
        self.assertIsNone(bot.pending_buy_order)
        self.assertEqual(bot.api.cancel_calls, 1)
        self.assertEqual(bot.api.get_calls, 1)

    def test_pending_buy_cancel_reconcile_preserves_partial_fill(self):
        class _FakeApi:
            def cancel_order(self, _uuid):
                return {"error": {"name": "canceled_order"}}

            def get_order(self, _uuid):
                return {
                    "state": "cancel",
                    "executed_volume": "1.5",
                    "trades_count": 1,
                    "executed_funds": "150",
                    "paid_fee": "0.075",
                }

        bot = TradingBot.__new__(TradingBot)
        bot.pending_buy_order = {"uuid": "pending-uuid", "order_type": "limit"}
        bot.api = _FakeApi()
        bot.logger = _SilentLogger()

        self.assertFalse(bot._cancel_pending_buy_order("test"))
        self.assertIsNotNone(bot.pending_buy_order)

    def test_resume_state_matches_last_buy_snapshot_after_partial_sell(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "trade_results.log"
            path.write_text(
                "2026-08-27 10:00:00,KRW-TEST,BUY,100,10,0,0,"
                "buy,entry_type=example,mode=live\n"
                "2026-08-27 10:05:00,KRW-TEST,BUY,90,10,0,0,"
                "avg_down,count=1,mode=live\n"
                "2026-08-27 10:10:00,KRW-TEST,PARTIAL_SELL,96,8,1,1000,"
                "partial-take-profit,mode=live\n",
                encoding="utf-8",
            )
            bot = TradingBot.__new__(TradingBot)
            bot.ticker = "KRW-TEST"
            bot.trade_log_path = path
            bot.logger = _SilentLogger()
            state = bot._get_resume_state_from_trade_log()
            self.assertEqual(state["logged_avg_price"], 95.0)
            self.assertEqual(state["logged_remaining_volume"], 12.0)
            matches, reason = bot._resume_state_matches_holding(
                state,
                avg_price=95.0,
                volume=12.0,
            )
            self.assertTrue(matches, reason)

    def test_non_live_trade_rows_are_detected(self):
        self.assertFalse(is_non_live_trade_reason("tp,mode=live"))
        self.assertTrue(is_non_live_trade_reason("sl,mode=shadow"))
        self.assertTrue(is_non_live_trade_reason("tp,mode=dry_run"))
        self.assertTrue(is_non_live_trade_reason("SIM-policy-SL"))
