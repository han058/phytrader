from collections import deque
from typing import Deque, Tuple


class TradeStrengthWindow:
    def __init__(self, window_sec: int):
        self.window_sec = window_sec
        self.buf: Deque[Tuple[float, float, str]] = deque()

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
        if total <= 1e-9:
            s = 0.0
        else:
            # 체결강도(%): 매수 체결금액 / (매수+매도) * 100
            s = (buy / total) * 100.0
        return s, total


class AbsorptionWindow:
    def __init__(self, window_sec: int):
        self.window_sec = window_sec
        self.buf: Deque[Tuple[float, float, float, float]] = deque()
        # (ts, sell_qty, buy_qty, mid_price)

    def add(self, ts: float, sell_qty: float, buy_qty: float, mid: float):
        self.buf.append((ts, float(sell_qty), float(buy_qty), float(mid)))
        self._trim(ts)

    def _trim(self, now_ts: float):
        while self.buf and (now_ts - self.buf[0][0]) > self.window_sec:
            self.buf.popleft()

    def metrics(self, now_ts: float) -> Tuple[float, float, float]:
        self._trim(now_ts)
        if len(self.buf) < 2:
            return 0.0, 0.0, 0.0

        _, sell0, _, mid0 = self.buf[0]
        _, sell1, _, mid1 = self.buf[-1]

        sell0 = max(sell0, 1e-9)
        mid0 = max(mid0, 1e-9)

        sell_decay_pct = (sell0 - sell1) / sell0
        price_rise_pct = (mid1 - mid0) / mid0
        absorption_score = max(0.0, sell_decay_pct) + 2.0 * max(0.0, price_rise_pct)
        return sell_decay_pct, price_rise_pct, absorption_score
