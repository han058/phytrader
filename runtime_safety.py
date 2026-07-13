"""Fail-closed switch and separate simulation and fill journals."""
from datetime import datetime, timedelta
from pathlib import Path
from typing import Optional, Tuple
from zoneinfo import ZoneInfo

BOT_DIR = Path(__file__).resolve().parent
TRADING_SWITCH_FILE = BOT_DIR / "trading_switch.txt"
REAL_TRADE_RESULTS_LOG = BOT_DIR / "trade_results.log"
DRY_RUN_TRADE_RESULTS_LOG = BOT_DIR / "dry_run_trade_results.log"
KST = ZoneInfo("Asia/Seoul")


def get_trading_switch_status(path: Optional[Path] = None) -> Tuple[bool, str]:
    """Return the live-buy switch state.

    The switch is intentionally fail-closed: a missing, unreadable, or malformed
    file must never enable live buying.
    """
    switch_path = Path(path) if path is not None else TRADING_SWITCH_FILE
    try:
        if not switch_path.exists():
            return False, "switch_missing"
        content = switch_path.read_text(encoding="utf-8").strip().lower()
        if content == "on":
            return True, "switch_on"
        if content == "off":
            return False, "switch_off"
        return False, f"switch_invalid:{content or 'empty'}"
    except Exception as exc:
        return False, f"switch_error:{type(exc).__name__}"


def is_trading_enabled(path: Optional[Path] = None) -> bool:
    enabled, _ = get_trading_switch_status(path)
    return enabled


def trade_mode(*, simulation_mode: Optional[str], dry_run: bool) -> str:
    if simulation_mode == "no_balance":
        return "shadow"
    if dry_run:
        return "dry_run"
    return "live"


def trade_log_path_for_mode(*, simulation_mode: Optional[str], dry_run: bool) -> Path:
    mode = trade_mode(simulation_mode=simulation_mode, dry_run=dry_run)
    if mode == "shadow":
        return SHADOW_TRADE_RESULTS_LOG
    if mode == "dry_run":
        return DRY_RUN_TRADE_RESULTS_LOG
    return REAL_TRADE_RESULTS_LOG


def is_non_live_trade_reason(reason: str) -> bool:
    text = str(reason or "").lower()
    return (
        "mode=shadow" in text
        or "mode=dry_run" in text
        or text.startswith("sim-")
    )


def get_trading_day_realized_profit_status(
    *,
    path: Optional[Path] = None,
    now: Optional[datetime] = None,
    excluded_tickers: Optional[set[str]] = None,
) -> Tuple[float, bool, str]:
    """Return current 09:00-KST trading-day realized PnL and read status."""
    excluded = set(excluded_tickers or ())
    log_path = Path(path) if path is not None else REAL_TRADE_RESULTS_LOG
    if not log_path.exists():
        return 0.0, True, "trade_log_missing_empty"

    now_kst = now or datetime.now(KST)
    if now_kst.tzinfo is None:
        now_kst = now_kst.replace(tzinfo=KST)
    else:
        now_kst = now_kst.astimezone(KST)
    trading_date = now_kst.date() if now_kst.hour >= 9 else (now_kst - timedelta(days=1)).date()
    day_start = datetime.combine(trading_date, datetime.min.time(), tzinfo=KST).replace(hour=9)
    day_end = day_start + timedelta(days=1)
    total = 0.0
    try:
        with log_path.open("r", encoding="utf-8", errors="ignore") as handle:
            for raw_line in handle:
                line = raw_line.strip()
                if not line:
                    continue
                raw_parts = line.split(",", 8)
                if len(raw_parts) >= 9 and raw_parts[1].isdigit():
                    ts_raw = raw_parts[0] + "," + raw_parts[1]
                    ticker = raw_parts[2].strip()
                    side = raw_parts[3].strip().upper()
                    profit_raw = raw_parts[7]
                    reason = raw_parts[8]
                else:
                    parts = line.split(",", 7)
                    if len(parts) < 8:
                        continue
                    ts_raw = parts[0]
                    ticker = parts[1].strip()
                    side = parts[2].strip().upper()
                    profit_raw = parts[6]
                    reason = parts[7]
                if ticker in excluded:
                    continue
                if side not in {"SELL", "PARTIAL_SELL"} or is_non_live_trade_reason(reason):
                    continue
                try:
                    ts = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S,%f")
                except ValueError:
                    try:
                        ts = datetime.strptime(ts_raw, "%Y-%m-%d %H:%M:%S")
                    except ValueError:
                        continue
                ts = ts.replace(tzinfo=KST)
                if ts < day_start or ts >= day_end:
                    continue
                try:
                    total += float(profit_raw or 0.0)
                except ValueError:
                    continue
        return total, True, "trade_log_ok"
    except Exception as exc:
        return 0.0, False, f"trade_log_error:{type(exc).__name__}"
