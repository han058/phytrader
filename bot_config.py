from dataclasses import dataclass
from datetime import datetime


@dataclass
class Position:
    ticker: str
    entry_price: float
    entry_volume: float
    entry_time: datetime
    highest_price: float


    def update_highest(self, current_price: float):
        if current_price > self.highest_price:
            self.highest_price = current_price
            return True
        return False

    def reduce_volume(self, amount: float):
        self.entry_volume = max(self.entry_volume - amount, 0)

    def get_profit_rate(self, current_price: float) -> float:
        """수수료 0.05% 반영된 실질 수익률"""
        FEE_RATE = 0.0005  # 0.05%
        net_buy_price = self.entry_price * (1 + FEE_RATE)
        net_sell_price = current_price * (1 - FEE_RATE)
        return ((net_sell_price - net_buy_price) / net_buy_price) * 100

    def get_gross_profit_rate(self, current_price: float) -> float:
        """수수료 미반영 수익률(단순 진입가 대비)"""
        return ((current_price - self.entry_price) / self.entry_price) * 100

    def get_peak_profit(self) -> float:
        """수수료 0.05% 반영된 최고점 실질 수익률"""
        FEE_RATE = 0.0005  # 0.05%
        net_buy_price = self.entry_price * (1 + FEE_RATE)
        net_sell_price = self.highest_price * (1 - FEE_RATE)
        return ((net_sell_price - net_buy_price) / net_buy_price) * 100
