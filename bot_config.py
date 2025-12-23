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
        return ((current_price - self.entry_price) / self.entry_price) * 100

    def get_peak_profit(self) -> float:
        return ((self.highest_price - self.entry_price) / self.entry_price) * 100
