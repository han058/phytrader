from datetime import datetime

import pytest
import account_reports as accounts
import coin_reports as reports


def test_legacy_partial_and_final_same_day_refresh(tmp_path, monkeypatch):
    monkeypatch.setattr(reports, "now", lambda: datetime(2026, 12, 31, 13, tzinfo=reports.KST))
    path = tmp_path / "fills"
    path.write_text("2026-11-01 10:00:00,KRW-X,BUY,100,1,0,0,entry\n"*42 +
                    "2026-12-30 09:00:00,KRW-X,PARTIAL_SELL,103,1,3,3,tp,reason\n")
    data = reports.trade_page(path, "trades", {})
    assert (len(data["items"]), data["pages"], data["total"]) == (40, 2, 3)
    assert data["items"][0]["reason"] == "tp,reason"
    with path.open("a") as f:
        f.write("2026-12-31 10:20:10,KRW-X,SELL,99,1,-1,-1,sl\nincomplete")
    profits = reports.trade_page(path, "profits", {"period":"week", "q":"x"})
    assert (profits["total"], profits["count"], profits["sells"], profits["invalid"]) == (2, 1, 2, 1)
    assert profits["items"][0]["partial"] == profits["items"][0]["closed"] == 1
    assert reports.overview(path)["today"] == -1 and reports.overview(path)["month"] == 2
    assert reports.trade_page(path, "trades", {"page": "2"})["count"] == 44
    assert reports.trade_page(path, "trades", {"period":"today", "side":"SELL"})["total"] == -1


def test_upbit_fee_inventory_carry_and_partial_cancel():
    def order(side, qty, amount, fee):
        return dict(market="KRW-X", side=side, executed_volume=str(qty), executed_funds=str(amount),
                    paid_fee=str(fee), created_at="2026-12-31T01:00:00+00:00", state="cancel")
    rows = accounts.upbit_rows([order("ask", 3, 90, 1), order("bid", 2, 200, 2),
                                 order("ask", 1, 110, 1), order("ask", 1, 98, 1)], [])
    assert [r["pnl"] for r in rows] == [-4, 8, None, None]
    assert rows[0]["at"].startswith("2026-12-31T10:")


def test_upbit_paging_and_no_double_count():
    def fetch(q):
        return [dict(uuid=str(i), market="KRW-T", created_at=str(i), executed_volume="1")
                for i in range(q["start_time"], q["end_time"] + 1)][:100]
    assert len(accounts.krw_orders(0, 123, fetch)) == 124
    with pytest.raises(reports.ReadFailure):
        accounts.krw_orders(0, 1, lambda q: fetch(dict(start_time=1, end_time=100)))


def test_kis_holdings_include_only_instruments_and_quantity():
    row = dict(pdno="111222", prdt_name="Example", hldg_qty="7", prpr="12345")
    holdings = accounts.kis_rows("holdings", [row, dict(row, hldg_qty="0")], {"tot_evlu_amt":"12345"})
    assert set(holdings) == {"items", "at"}
    assert holdings["items"] == [dict(name="Example", ticker="111222", qty=7)]


def test_kis_aggregate_and_disagreement():
    row = dict(pdno="111222", prdt_name="주식", rlzt_pfls="30", buy_amt="0", sll_amt="130",
               sll_qty="1", fee="1", tl_tax="2")
    items = accounts.kis_rows("profits", [row, dict(row, rlzt_pfls="-10")], {"tot_rlzt_pfls":"20"})
    assert len(items) == 1 and items[0]["pnl"] == 20 and items[0]["tax"] == 4
    with pytest.raises(reports.ReadFailure):
        accounts.kis_rows("profits", [row], {"tot_rlzt_pfls":"40"})
