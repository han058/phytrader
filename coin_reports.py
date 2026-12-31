"""Read-only calendar reports for a caller-provided fill log. No account access."""
from datetime import datetime, timedelta, timezone
from functools import lru_cache
import math

KST = timezone(timedelta(hours=9))
PAGE_SIZE = 40
SELLS = {"PARTIAL_SELL", "SELL"}


def now():
    return datetime.now(KST)


def number(x):
    value = float(x)
    if not math.isfinite(value):
        raise ValueError("Invalid amount")
    return value


@lru_cache(maxsize=1)
def _events(path, version):
    rows = []
    invalid = 0
    with path.open("rb") as f:
        for line in f:
            if not line.strip():
                continue
            try:
                # The runner appends a complete line. The reason itself may contain commas.
                if not line.endswith(b"\n"):
                    raise ValueError("Incomplete record")
                ts, ticker, side, price, qty, rate, pnl, reason = line.decode().strip().split(",", 7)
                if side not in SELLS and side != "BUY":
                    raise ValueError("Unknown side")
                stamp = datetime.strptime(ts, "%Y-%m-%d %H:%M:%S")
                rows.append(dict(at=stamp.isoformat(), ticker=ticker, side=side, price=number(price),
                                 qty=number(qty), rate=number(rate), pnl=int(pnl) if side in SELLS else 0,
                                 reason=reason))
            except (ValueError, OverflowError):
                invalid += 1
    rows.reverse()
    rows.sort(key=lambda r: r["at"], reverse=True)
    return rows, invalid


def events(path):
    stat = path.stat()
    return _events(path, (stat.st_dev, stat.st_ino, stat.st_size, stat.st_mtime_ns, stat.st_ctime_ns))


def realized(rows):
    totals = {}
    for row in rows:
        if row["side"] not in SELLS:
            continue
        item = totals.setdefault(row["ticker"], dict(ticker=row["ticker"], at=row["at"],
                                  pnl=0, partial=0, closed=0, reason=row["reason"]))
        item["partial" if row["side"] == "PARTIAL_SELL" else "closed"] += 1
        item["pnl"] += row["pnl"]
    return list(totals.values())


def trade_page(path, view, args, *, export=False):
    rows, invalid = events(path)
    day = now().date()
    cutoff = {"all": "", "today": day.isoformat(), "week": (day - timedelta(days=6)).isoformat(),
              "month": day.replace(day=1).isoformat()}[args.get("period", "all")]
    term = args.get("q", "").upper().strip()
    side = args.get("side", "") if view == "trades" else ""
    filtered = [r for r in rows if r["at"] >= cutoff and term in r["ticker"]
                and (not side or r["side"] == side) and (view == "trades" or r["side"] in SELLS)]
    items = filtered if view == "trades" else realized(filtered)
    pages = max(1, math.ceil(len(items) / PAGE_SIZE))
    page = min(pages, max(1, int(args.get("page", "1"))))
    return dict(items=items if export else items[(page-1)*PAGE_SIZE:page*PAGE_SIZE],
                page=page, pages=pages, count=len(items), invalid=invalid,
                start=filtered[-1]["at"] if filtered else None, end=filtered[0]["at"] if filtered else None,
                total=sum(r["pnl"] for r in filtered), sells=sum(r["side"] in SELLS for r in filtered))


def overview(path):
    rows, invalid = events(path)
    today = now().date().isoformat()
    sells = [r for r in rows if r["side"] in SELLS]
    return dict(today=sum(r["pnl"] for r in sells if r["at"].startswith(today)),
                month=sum(r["pnl"] for r in sells if r["at"].startswith(today[:7])),
                bought=next((r for r in rows if r["side"] == "BUY"), None),
                sold=sells[0] if sells else None, invalid=invalid)


class ReadFailure(Exception):
    pass
