"""Broker report transformations for supplied rows. No credentials or API client."""
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
import time

from coin_reports import KST, ReadFailure, now, number


def amount(row, key):
    return number(str(row[key]).replace(",", ""))


def kis_rows(view, rows, total):
    if view == "holdings":
        items = [dict(name=r["prdt_name"], ticker=r["pdno"], qty=amount(r, "hldg_qty"))
                 for r in rows if amount(r, "hldg_qty") > 0]
        return dict(items=items, at=now().isoformat(timespec="seconds"))
    if view == "profits":
        # TTTC8715R supplies one row per date/instrument, not one per instrument.
        grouped = {}
        for r in rows:
            item = grouped.setdefault(r["pdno"], dict(name=r["prdt_name"], ticker=r["pdno"],
                                      pnl=0, buy=0, sell=0, qty=0, fee=0, tax=0))
            for key, field in (("buy", "buy_amt"), ("sell", "sll_amt"), ("qty", "sll_qty"),
                               ("pnl", "rlzt_pfls"), ("fee", "fee"), ("tax", "tl_tax")):
                item[key] += amount(r, field)
        if "tot_rlzt_pfls" in total and sum(r["pnl"] for r in grouped.values()) != amount(total, "tot_rlzt_pfls"):
            raise ReadFailure("incomplete")
        return [r for r in grouped.values() if r["qty"] or r["pnl"]]
    entries = []
    for r in rows:
        qty = amount(r, "tot_ccld_qty")
        if qty <= 0:
            continue
        stamp = datetime.strptime(r["ord_dt"] + r["ord_tmd"], "%Y%m%d%H%M%S")
        entries.append(dict(at=stamp.isoformat(), name=r["prdt_name"], ticker=r["pdno"],
                            side={"01": "SELL", "02": "BUY"}[r["sll_buy_dvsn_cd"]],
                            qty=qty, price=amount(r, "avg_prvs"), funds=amount(r, "tot_ccld_amt")))
    return sorted(entries, key=lambda item: item["at"], reverse=True)


def krw_orders(begin, end, fetch):
    # Upbit returns <=100 closed orders per request, including partially filled cancellations.
    # Split saturated windows. Never silently accept a truncated history.
    stack, orders = [(begin, end)], {}
    deadline = time.monotonic() + 12
    for _ in range(32):
        if not stack:
            break
        if time.monotonic() > deadline:
            raise ReadFailure("incomplete")
        left, right = stack.pop()
        if right - left > 7 * 86400000 - 1:
            mid = left + 7 * 86400000 - 1
        else:
            rows = fetch(dict(start_time=left, end_time=right, limit=100))
            for row in rows:
                if row["market"].startswith("KRW-") and Decimal(row["executed_volume"]) > 0:
                    orders[row["uuid"]] = row
            if len(rows) < 100:
                continue
            mid = (left + right) // 2
        if right - left < 2:
            raise ReadFailure("incomplete")
        stack.extend([(mid, right), (left, mid)])
    if stack:
        raise ReadFailure("incomplete")
    return sorted(orders.values(), key=lambda r: r["created_at"])


def upbit_rows(orders, balances):
    # Infer opening inventory from the ending balance, including locked units.
    # A sell with carried-in stock has unknown cost until the inventory reaches zero.
    # This is an estimate, not a reconstruction of transfers or non-KRW fills.
    opening, inventory = {}, {}
    for r in balances:
        opening["KRW-" + r["currency"]] = Decimal(r["balance"]) + Decimal(r["locked"])
    for r in orders:
        key = r["market"]
        change = Decimal(r["executed_volume"]) * (-1 if r["side"] == "bid" else 1)
        opening[key] = opening.get(key, 0) + change
    result = []
    for r in orders:
        ticker = r["market"]
        qty = Decimal(r["executed_volume"])
        funds, fee = Decimal(r["executed_funds"]), Decimal(r["paid_fee"])
        units, cost = inventory.get(ticker, (opening[ticker], None if opening[ticker] else Decimal(0)))
        pnl = rate = None
        if r["side"] == "bid":
            units += qty
            if cost is not None:
                cost += funds + fee
        else:
            if cost is not None and units >= qty and cost > 0:
                basis = cost * qty / units
                delta = funds - fee - basis
                pnl = int(delta.quantize(Decimal(1), rounding=ROUND_HALF_UP))
                rate = number(100 * delta / basis)
                cost -= basis
            else:
                cost = None
            units -= qty
            if units == 0 and opening[ticker] >= 0:
                cost = Decimal(0)
        inventory[ticker] = units, cost
        result.append(dict(ticker=ticker, side={"bid":"BUY", "ask":"SELL"}[r["side"]],
                           at=datetime.fromisoformat(r["created_at"]).astimezone(KST).isoformat(),
                           qty=number(qty), price=number(funds/qty), funds=number(funds),
                           fee=number(fee), pnl=pnl, rate=rate))
    return result[::-1]
