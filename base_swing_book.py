"""Order book depth and a paper-only subset of the SQLite position ledger."""
from contextlib import closing, contextmanager
import math
import sqlite3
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


class SwingBook:
    """Record intent before settlement. A replayed fill cannot change balances."""

    def __init__(self, path):
        self.path = str(path)
        with self.db() as c:
            c.execute("""CREATE TABLE IF NOT EXISTS swings (
                id TEXT PRIMARY KEY, ticker TEXT NOT NULL,
                status TEXT NOT NULL CHECK(status IN ('opening','open','selling','closed','cancelled')),
                entry REAL, qty REAL, fee_rate REAL, seq INTEGER DEFAULT 0,
                pending TEXT UNIQUE, purpose TEXT, requested REAL, pending_since REAL)""")
            c.execute("""CREATE TABLE IF NOT EXISTS fills (
                id TEXT PRIMARY KEY, campaign TEXT, ticker TEXT, action TEXT,
                reason TEXT, ts TEXT, price REAL, qty REAL, pnl REAL, pct REAL)""")

    @contextmanager
    def db(self):
        with closing(sqlite3.connect(self.path, timeout=5)) as c:
            c.row_factory = sqlite3.Row
            with c:
                yield c

    def rows(self):
        with self.db() as c:
            return [dict(r) for r in c.execute(
                "SELECT * FROM swings WHERE status IN ('opening','open','selling') ORDER BY id"
            )]

    def claim(self, key, ticker, qty, now):
        qty = float(qty_string(qty))
        if not math.isfinite(qty) or qty <= 0:
            raise ValueError("invalid entry quantity")
        pending = f"{key}-b"
        with self.db() as c:
            ok = c.execute("""INSERT INTO swings(id,ticker,status,pending,purpose,requested,pending_since)
                              VALUES(?,?,'opening',?,'entry',?,?) ON CONFLICT(id) DO NOTHING""",
                           (key, ticker, pending, qty, now.timestamp())).rowcount
        return pending if ok else None

    def sell_intent(self, row, purpose, qty, now):
        qty = float(qty_string(qty))
        if not math.isfinite(qty) or qty <= 0:
            return None
        seq = row["seq"] + 1
        oid = f"{row['id']}-s{seq}"
        with self.db() as c:
            ok = c.execute("""UPDATE swings SET status='selling',pending=?,purpose=?,requested=?,seq=?,pending_since=?
                              WHERE id=? AND status='open' AND seq=? AND qty>=?""",
                           (oid, purpose, qty, seq, now.timestamp(), row["id"], row["seq"], qty)).rowcount
        return oid if ok else None

    def settle(self, key, oid, qty, funds, fee, now):
        """Apply the terminal executed quantity, including a partially filled cancellation."""
        with self.db() as c:
            c.execute("BEGIN IMMEDIATE")
            r = c.execute("SELECT * FROM swings WHERE id=? AND pending=?", (key, oid)).fetchone()
            if not r:
                return False
            if not all(math.isfinite(x) and x >= 0 for x in (qty, funds, fee)) or qty > r["requested"]:
                raise ValueError("invalid fill quantities")
            buy = r["status"] == "opening"
            if not qty:
                if funds or fee:
                    raise ValueError("zero quantity with settlement")
                c.execute("UPDATE swings SET status=?,pending=NULL WHERE id=?",
                          ("cancelled" if buy else "open", key))
                return True
            if not funds:
                raise ValueError("missing settled funds")
            px = funds / qty
            if buy:
                c.execute("""UPDATE swings SET status='open',pending=NULL,qty=?,entry=?,fee_rate=?
                             WHERE id=?""", (qty, px, fee / funds, key))
                pnl = pct = 0.
                action = "BUY"
            else:
                remaining = float(Decimal(str(r["qty"])) - Decimal(str(qty)))
                c.execute("UPDATE swings SET status=?,pending=NULL,qty=? WHERE id=?",
                          ("open" if remaining else "closed", remaining, key))
                action = "PARTIAL_SELL" if remaining else "SELL"
                cost = r["entry"] * qty * (1 + r["fee_rate"])
                pnl = funds - fee - cost
                pct = 100 * pnl / cost
            c.execute("INSERT INTO fills VALUES(?,?,?,?,?,?,?,?,?,?)",
                      (oid, key, r["ticker"], action, r["purpose"], now.isoformat(), px, qty, pnl, pct))
            return True
