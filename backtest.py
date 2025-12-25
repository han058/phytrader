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
    end_time: Optional[str] = None,
    count: int = 200,
) -> Optional[pd.DataFrame]:
    """
    과거 OHLCV 데이터 가져오기
    - end_time: 종료 시각 (KST, 'YYYY-MM-DD HH:mm' 또는 'YYYYMMDD HH:mm' 형식)
    - count: 가져올 캔들 수 (기본 200)
    """
    try:
        to_time_str = None
        parsed_time_kst = None
        if end_time is not None:
            # 날짜 문자열 파싱 (KST 시간으로 해석)
            try:
                # 'YYYY-MM-DD HH:mm' 형식 시도
                parsed_time_kst = datetime.strptime(end_time, "%Y-%m-%d %H:%M")
            except ValueError:
                try:
                    # 'YYYYMMDD HH:mm' 형식 시도
                    parsed_time_kst = datetime.strptime(end_time, "%Y%m%d %H:%M")
                except ValueError:
                    try:
                        # 'YYYY-MM-DD HH:mm:ss' 형식 시도
                        parsed_time_kst = datetime.strptime(end_time, "%Y-%m-%d %H:%M:%S")
                    except ValueError:
                        print(f"날짜 형식 오류: {end_time} (지원 형식: 'YYYY-MM-DD HH:mm' 또는 'YYYYMMDD HH:mm')")
                        return None

            # KST를 UTC로 변환 (KST = UTC + 9시간, 따라서 9시간을 빼야 함)
            parsed_time_utc = parsed_time_kst - timedelta(hours=9)

            # ISO 8601 형식 문자열로 변환 (Upbit API 요구사항)
            # 형식: "YYYY-MM-DD HH:MM:SS" (UTC 시간)
            to_time_str = parsed_time_utc.strftime("%Y-%m-%d %H:%M:%S")

        if to_time_str is None:
            df = pyupbit.get_ohlcv(ticker, interval=interval, count=count)
        else:
            # ISO 8601 형식 문자열을 pyupbit에 전달
            df = pyupbit.get_ohlcv(ticker, interval=interval, count=count, to=to_time_str)

        if df is None or len(df) == 0:
            print("데이터 가져오기 실패")
            return None

        df = df.sort_index()

        # to 파라미터가 제대로 작동하지 않으면 경고만 출력 (필터링하지 않음)
        if parsed_time_kst is not None:
            max_time = df.index.max()
            # df.index는 KST 시간이므로 KST로 비교
            if max_time > parsed_time_kst:
                print(f"  [경고] 요청한 종료 시각({end_time} KST)보다 최신 데이터가 반환됨: {max_time}")

        print(f"  데이터: {df.index.min()} ~ {df.index.max()} ({len(df)}개)")
        if parsed_time_kst is not None:
            print(f"  요청한 종료 시각: {end_time} (KST)")
        return df

    except Exception as e:
        print(f"Error fetching {ticker}: {e}")
        return None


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
