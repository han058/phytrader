import math
from decimal import Decimal, ROUND_DOWN


def qty_string(qty):
    return format(Decimal(str(qty)).quantize(Decimal(".00000001"), rounding=ROUND_DOWN), "f")


def book_fill(book, qty, side):
    """Sweep visible depth, never synthesize missing liquidity."""
    left, cost = qty, 0.
    if not math.isfinite(qty) or qty <= 0:
        return None
    for u in book["orderbook_units"]:
        p, size = float(u[side+"_price"]), float(u[side+"_size"])
        if not all(math.isfinite(x) and x > 0 for x in (p,size)):
            return None
        take = min(left, size)
        cost += take*p
        left -= take
        if left <= qty*1e-12:
            return cost/qty
    return None
