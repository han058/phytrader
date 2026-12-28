"""Historical page retrieval and backtest reporting."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Dict, List, Optional
import time

import numpy as np
import pandas as pd
import pyupbit
from bot_config import Position
from ohlcv_timegrid import interval_minutes, normalize_ohlcv_time_grid
from signal_verifier import SignalVerifier
from strategy import TradingStrategy

API_SINGLE_LIMIT = 200


def fetch_ohlcv_period(
    ticker: str,
    interval: str = "minute5",
    end_time: Optional[str] = None,
    count: int = 400,
) -> Optional[pd.DataFrame]:
    """
    과거 OHLCV 데이터 가져오기 (페이지네이션 지원)
    - end_time: 종료 시각 (KST, 'YYYY-MM-DD HH:mm' 또는 'YYYYMMDD HH:mm' 형식)
    - count: 가져올 캔들 수 (기본 400, 200개 초과시 페이지네이션)
    """
    try:
        to_time_str = None
        parsed_time_kst = None
        if end_time is not None:
            try:
                parsed_time_kst = datetime.strptime(end_time, "%Y-%m-%d %H:%M")
            except ValueError:
                try:
                    parsed_time_kst = datetime.strptime(end_time, "%Y%m%d %H:%M")
                except ValueError:
                    try:
                        parsed_time_kst = datetime.strptime(end_time, "%Y-%m-%d %H:%M:%S")
                    except ValueError:
                        print(f"날짜 형식 오류: {end_time} (지원 형식: 'YYYY-MM-DD HH:mm' 또는 'YYYYMMDD HH:mm')")
                        return None

            parsed_time_utc = parsed_time_kst - timedelta(hours=9)
            to_time_str = parsed_time_utc.strftime("%Y-%m-%d %H:%M:%S")

        # 페이지네이션으로 데이터 수집
        dfs = []
        remaining = count
        current_to = to_time_str

        while remaining > 0:
            fetch_count = min(remaining, API_SINGLE_LIMIT)

            if current_to is None:
                df_part = pyupbit.get_ohlcv(ticker, interval=interval, count=fetch_count)
            else:
                df_part = pyupbit.get_ohlcv(ticker, interval=interval, count=fetch_count, to=current_to)

            if df_part is None or len(df_part) == 0:
                break

            dfs.append(df_part)
            remaining -= len(df_part)

            # 다음 요청을 위해 가장 오래된 캔들 시각 - 1분 (UTC)
            oldest_time = df_part.index.min()
            oldest_utc = oldest_time - timedelta(hours=9, minutes=1)  # KST -> UTC - 1분
            current_to = oldest_utc.strftime("%Y-%m-%d %H:%M:%S")

            if len(df_part) < fetch_count:
                break

            time.sleep(0.12)  # Rate limit

        if not dfs:
            print("데이터 가져오기 실패")
            return None

        # 병합 및 정렬
        df = pd.concat(dfs)
        df = df[~df.index.duplicated(keep='last')]
        df = df.sort_index()
        minutes = interval_minutes(interval)
        if minutes is not None:
            df = normalize_ohlcv_time_grid(
                df,
                minutes=minutes,
                end=parsed_time_kst or datetime.now(),
                limit=count,
            )

        if parsed_time_kst is not None:
            max_time = df.index.max()
            if max_time > parsed_time_kst:
                print(f"  [경고] 요청 종료 시각({end_time} KST)보다 최신 데이터 반환: {max_time}")

        print(f"  데이터: {df.index.min()} ~ {df.index.max()} ({len(df)}개)")
        if parsed_time_kst is not None:
            print(f"  요청한 종료 시각: {end_time} (KST)")
        return df
    except Exception as e:
        print(f"Error fetching {ticker}: {e}")
        return None


def summarize_trades(trades: List[Dict]) -> Dict:
    """Summarize completed round trips, not the mark of an open position."""
    if not trades:
        return {"total_trades": 0}

    profits = [t["profit_pct"] for t in trades]
    wins = [p for p in profits if p > 0]
    losses = [p for p in profits if p <= 0]

    stats = {
        "total_trades": len(trades),
        "wins": len(wins),
        "losses": len(losses),
        "win_rate": len(wins) / len(trades) * 100,
        "total_profit_pct": sum(profits),
        "avg_profit_pct": sum(profits) / len(profits),
        "max_profit_pct": max(profits),
        "max_loss_pct": min(profits),
        "avg_hold_candles": sum(t["hold_candles"] for t in trades) / len(trades),
    }

    # 청산 이유별 통계
    exit_reasons: Dict[str, Dict[str, float]] = {}
    for t in trades:
        reason = t["exit_reason"]
        if reason not in exit_reasons:
            exit_reasons[reason] = {"count": 0, "profit_sum": 0}
        exit_reasons[reason]["count"] += 1
        exit_reasons[reason]["profit_sum"] += t["profit_pct"]
    stats["exit_reasons"] = exit_reasons

    return stats


def run_backtest(frame: pd.DataFrame, *, ticker: str, strategy: TradingStrategy,
                 fee_rate: float, slippage: float) -> tuple[List[Dict], Dict, Optional[Position]]:
    """Replay closed 5-minute bars; enter and exit on the next traded open."""
    if not 0 <= fee_rate < 1 or not 0 <= slippage < 1:
        raise ValueError("costs must be fractions in [0, 1)")
    if frame.empty:
        return [], summarize_trades([]), None
    if not isinstance(frame.index, pd.DatetimeIndex) or frame.index.hasnans or not frame.index.is_unique:
        raise ValueError("unique candle timestamps required")
    if any((frame.index - frame.index.min()) % pd.Timedelta(minutes=5) != pd.Timedelta(0)):
        raise ValueError("expected a 5-minute grid")
    prices = frame[["open", "high", "low", "close"]].astype(float)
    if not (np.isfinite(prices) & (prices > 0)).all().all():
        raise ValueError("missing or invalid candle price")
    grid = normalize_ohlcv_time_grid(frame, minutes=5)
    decisions = strategy.decisions(grid)
    verifier = SignalVerifier()
    trades = []
    position = None
    pending = "hold"
    for i, (timestamp, row) in enumerate(grid.iterrows()):
        if not row["_actual_candle"]:
            continue
        # The warning status is known at the open. No other data from this
        # candle (especially its high or low) determines a pending fill.
        warning = row.get("warning")
        eligible = isinstance(warning, (bool, np.bool_)) and not warning
        if pending == "buy" and position is None and eligible:
            price = row["open"] * (1 + slippage)
            position = Position(ticker, price, 1.0, timestamp, price, fee_rate)
            entry_idx = i
        elif pending == "sell" and position is not None:
            price = row["open"] * (1 - slippage)
            path = grid.iloc[entry_idx:i]
            trades.append({
                "entry_time": position.entry_time, "entry_price": position.entry_price,
                "exit_time": timestamp, "exit_price": price,
                "profit_pct": position.get_profit_rate(price), "hold_candles": i - entry_idx,
                "drawdown_pct": verifier.get_path_drawdown_pct(
                    path, position.entry_time, timestamp, position.entry_price
                ),
                "entry_type": "example_ema", "exit_reason": "example_down",
            })
            position = None
        if position is not None:
            position.update_highest(row["high"])
        pending = decisions.iat[i]
        if pending == "buy" and not eligible:
            pending = "hold"
    return trades, summarize_trades(trades), position



def print_results(trades: List[Dict], stats: Dict):
    """결과 출력"""
    if not trades:
        print("\n거래 없음")
        return

    print(f"\n{'='*60}")
    print("백테스트 결과")
    print(f"{'='*60}")

    print(f"\n총 거래 수: {stats['total_trades']}")
    print(f"승리: {stats['wins']} / 패배: {stats['losses']}")
    print(f"승률: {stats['win_rate']:.1f}%")

    print(f"\n거래별 수익률 단순합: {stats['total_profit_pct']:+.2f}%")
    print(f"평균 수익률: {stats['avg_profit_pct']:+.2f}%")
    print(f"최대 수익: {stats['max_profit_pct']:+.2f}%")
    print(f"최대 손실: {stats['max_loss_pct']:+.2f}%")
    print(f"평균 보유 시간: {stats['avg_hold_candles']:.1f} 캔들 ({stats['avg_hold_candles']*5:.0f}분)")

    print("\n청산 이유별 통계:")
    for reason, data in stats.get("exit_reasons", {}).items():
        avg_profit = data["profit_sum"] / data["count"] if data["count"] > 0 else 0
        print(f"  {reason}: {data['count']}건, 평균 {avg_profit:+.2f}%")

    print(f"\n{'='*60}")
    print("개별 거래 내역 (전체)")
    print(f"{'='*60}")
    print(f"{'No':>3} | {'진입시간':^14} | {'진입가':>12} | {'매도시간':^14} | {'매도가':>12} | {'수익률':>8} | {'유형':^12} | {'이유'}")
    print("-" * 110)

    for i, t in enumerate(trades, 1):
        print(
            f"{i:3} | {t['entry_time'].strftime('%m/%d %H:%M'):^14} | {t['entry_price']:>12,.2f} | "
              f"{t['exit_time'].strftime('%m/%d %H:%M'):^14} | {t['exit_price']:>12,.2f} | "
            f"{t['profit_pct']:>+7.2f}% | {t['entry_type']:^12} | {t['exit_reason']}"
        )


def _parse_end_date(end_time: Optional[str]) -> Optional[datetime]:
    if end_time is None:
        return None
    for fmt in ("%Y-%m-%d %H:%M", "%Y%m%d %H:%M", "%Y-%m-%d %H:%M:%S"):
        try:
            return datetime.strptime(end_time, fmt)
        except ValueError:
            continue
    return None
