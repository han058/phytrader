"""Rolling trade strength from an ordered exchange trade stream."""
from collections import deque
from typing import Deque, Tuple


class TradeStrengthWindow:
    """
    Upbit trade stream에는 ask_bid(ASK/BID)이 포함됩니다.
    - BID: 매수 공격(ask를 때림)으로 간주
    - ASK: 매도 공격(bid를 때림)으로 간주
    """
    def __init__(self, window_sec: int):
        self.window_sec = window_sec
        self.buf: Deque[Tuple[float, float, str]] = deque()  # (ts, value_krw, ask_bid)

    def add(self, ts: float, price: float, volume: float, ask_bid: str):
        value = float(price) * float(volume)
        self.buf.append((ts, value, ask_bid))
        self._trim(ts)

    def _trim(self, now_ts: float):
        while self.buf and (now_ts - self.buf[0][0]) > self.window_sec:
            self.buf.popleft()

    def strength(self, now_ts: float) -> Tuple[float, float]:
        self._trim(now_ts)
        buy = 0.0
        sell = 0.0
        for _, v, side in self.buf:
            if side == "BID":
                buy += v
            elif side == "ASK":
                sell += v
        total = buy + sell
        if sell <= 1e-9:
            s = 999.0 if buy > 0 else 0.0
        else:
            s = (buy / sell) * 100.0
        return s, total
