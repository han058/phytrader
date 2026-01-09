from collections import defaultdict
from datetime import datetime


def calculate_profit(orders: list, exclude: set = None) -> dict:
    """종목별 손익 계산 (정산금액 기준)"""
    if exclude is None:
        exclude = set()

    # 종목별 데이터 집계
    stats = defaultdict(lambda: {
        "buy_count": 0,
        "sell_count": 0,
        "buy_funds": 0.0,           # 매수 체결 금액
        "sell_funds": 0.0,          # 매도 체결 금액
        "buy_fee": 0.0,             # 매수 수수료
        "sell_fee": 0.0,            # 매도 수수료
        "buy_volume": 0.0,          # 매수 수량
        "sell_volume": 0.0,         # 매도 수량
        "buy_settlement": 0.0,      # 매수 정산금액 (지출)
        "sell_settlement": 0.0,     # 매도 정산금액 (수입)
    })

    for order in orders:
        market = order.get("market", "UNKNOWN")

        # 제외 종목 스킵
        if market in exclude:
            continue

        side = order.get("side")  # bid: 매수, ask: 매도
        executed_funds = float(order.get("executed_funds", 0))
        paid_fee = float(order.get("paid_fee", 0))
        executed_volume = float(order.get("executed_volume", 0))

        if executed_funds == 0:
            continue

        if side == "bid":  # 매수
            stats[market]["buy_count"] += 1
            stats[market]["buy_funds"] += executed_funds
            stats[market]["buy_fee"] += paid_fee
            stats[market]["buy_volume"] += executed_volume
            # 매수 정산금액 = 거래금액 + 수수료 (지출)
            stats[market]["buy_settlement"] += executed_funds + paid_fee
        elif side == "ask":  # 매도
            stats[market]["sell_count"] += 1
            stats[market]["sell_funds"] += executed_funds
            stats[market]["sell_fee"] += paid_fee
            stats[market]["sell_volume"] += executed_volume
            # 매도 정산금액 = 거래금액 - 수수료 (수입)
            stats[market]["sell_settlement"] += executed_funds - paid_fee

    # 손익 계산 (정산금액 기준)
    results = {}
    for market, data in stats.items():
        # 실현 손익 = 매도 정산금액 - 매수 정산금액
        realized_profit = data["sell_settlement"] - data["buy_settlement"]

        results[market] = {
            **data,
            "realized_profit": realized_profit,
            "remaining_volume": data["buy_volume"] - data["sell_volume"],
        }

    return results


def print_report(results: dict, start_dt: datetime, end_dt: datetime, exclude: set = None):
    """리포트 출력"""
    print("\n" + "=" * 80)
    print(f"📊 손익 리포트: {start_dt.strftime('%Y-%m-%d')} ~ {end_dt.strftime('%Y-%m-%d')}")
    if exclude:
        print(f"   (제외 종목: {', '.join(sorted(exclude))})")
    print("=" * 80)

    if not results:
        print("거래 내역이 없습니다.")
        return

    # 손익 기준 정렬
    sorted_results = sorted(results.items(), key=lambda x: x[1]["realized_profit"], reverse=True)

    total_profit = 0
    total_buy = 0
    total_sell = 0
    total_fee = 0

    print(f"\n{'종목':<12} {'매수횟수':>6} {'매도횟수':>6} {'매수정산':>14} {'매도정산':>14} {'손익':>14}")
    print("-" * 72)

    for market, data in sorted_results:
        profit = data["realized_profit"]
        total_profit += profit
        total_buy += data["buy_settlement"]
        total_sell += data["sell_settlement"]
        total_fee += data["buy_fee"] + data["sell_fee"]

        profit_str = f"{profit:+,.0f}"
        if profit > 0:
            profit_str = f"\033[92m{profit_str}\033[0m"  # 녹색
        elif profit < 0:
            profit_str = f"\033[91m{profit_str}\033[0m"  # 빨간색

        remaining = data["remaining_volume"]
        remaining_str = f" (보유중)" if remaining > 0.0001 else ""

        print(f"{market:<12} {data['buy_count']:>6} {data['sell_count']:>6} {data['buy_settlement']:>14,.0f} {data['sell_settlement']:>14,.0f} {profit_str:>14}{remaining_str}")

    print("-" * 72)

    # 총계
    total_profit_str = f"{total_profit:+,.0f}"
    if total_profit > 0:
        total_profit_str = f"\033[92m{total_profit_str}\033[0m"
    elif total_profit < 0:
        total_profit_str = f"\033[91m{total_profit_str}\033[0m"

    print(f"{'총계':<12} {'':>6} {'':>6} {total_buy:>14,.0f} {total_sell:>14,.0f} {total_profit_str:>14}")
    print(f"\n📋 총 수수료: {total_fee:,.0f}원")

    # 수익률 계산
    if total_buy > 0:
        roi = (total_profit / total_buy) * 100
        roi_str = f"{roi:+.2f}%"
        if roi > 0:
            roi_str = f"\033[92m{roi_str}\033[0m"
        elif roi < 0:
            roi_str = f"\033[91m{roi_str}\033[0m"
        print(f"\n💰 총 수익률: {roi_str} (수수료 포함)")

    print("=" * 80)
