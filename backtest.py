"""Historical page retrieval and backtest reporting."""
from __future__ import annotations

from datetime import datetime, timedelta
from typing import Dict, List, Optional
import time

import pandas as pd
import pyupbit
from ohlcv_timegrid import interval_minutes, normalize_ohlcv_time_grid

API_SINGLE_LIMIT = 200


def fetch_ohlcv_period(
    ticker: str,
    interval: str = "minute5",
    days: int = 1,
    start_time: Optional[datetime] = None,
    end_time: Optional[datetime] = None,
) -> Optional[pd.DataFrame]:
    """
    과거 OHLCV 데이터 가져오기
    - days: N일치 데이터 (start_time/end_time 없을 때 사용)
    - start_time/end_time: 특정 시간 범위 지정
    pyupbit은 한 번에 200개까지만 가져올 수 있으므로 반복 호출
    """
    all_data = []

    # 5분봉 기준 하루 = 288개
    if interval == "minute5":
        candles_per_day = 288
        interval_minutes = 5
    elif interval == "minute1":
        candles_per_day = 1440
        interval_minutes = 1
    else:
        candles_per_day = 288
        interval_minutes = 5

    # 시작/종료 시각이 지정된 경우
    if start_time and end_time:
        duration = end_time - start_time
        total_minutes = duration.total_seconds() / 60
        total_candles = int(total_minutes / interval_minutes) + 100  # 여유분
        to_date = end_time + timedelta(minutes=interval_minutes)
    else:
        total_candles = candles_per_day * days
        to_date = None  # None이면 현재 시각 기준

    fetched = 0

    while fetched < total_candles:
        try:
            count = min(200, total_candles - fetched)

            if to_date is None:
                df = pyupbit.get_ohlcv(ticker, interval=interval, count=count)
            else:
                df = pyupbit.get_ohlcv(ticker, interval=interval, count=count, to=to_date)

            if df is None or len(df) == 0:
                break

            all_data.append(df)

            # 다음 호출을 위해 가장 오래된 캔들 시각 - 1분으로 설정
            oldest_time = df.index.min()
            to_date = oldest_time - timedelta(minutes=1)

            # 시작 시각 이전이면 중단
            if start_time and oldest_time < start_time:
                break

            fetched += len(df)
            print(f"  가져온 데이터: {df.index.min()} ~ {df.index.max()} ({len(df)}개)")
            time.sleep(0.15)  # Rate limit

        except Exception as e:
            print(f"Error fetching {ticker}: {e}")
            break

    if not all_data:
        return None

    result = pd.concat(all_data)
    result = result.sort_index()
    result = result[~result.index.duplicated(keep='first')]

    # 시작/종료 시각으로 필터링
    if start_time:
        result = result[result.index >= start_time]
    if end_time:
        result = result[result.index <= end_time]

    return result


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
    print(f"\n총 수익률: {stats['total_profit_pct']:+.2f}%")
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
    print(f"{'No':>3} | {'진입시간':^14} | {'진입가':>12} | {'매도시간':^14} | {'매도가':>12} | {'수익률':>8} | {'이유'}")
    print("-" * 90)

    for i, t in enumerate(trades, 1):
        print(f"{i:3} | {t['entry_time'].strftime('%m/%d %H:%M'):^14} | {t['entry_price']:>12,.2f} | "
              f"{t['exit_time'].strftime('%m/%d %H:%M'):^14} | {t['exit_price']:>12,.2f} | "
              f"{t['profit_pct']:>+7.2f}% | {t['exit_reason']}")
