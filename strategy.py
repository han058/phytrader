"""Example policy for the public replay. Not a production strategy."""
from dataclasses import dataclass

import pandas as pd


@dataclass(frozen=True)
class TradingStrategy:
    """An illustrative long/flat policy based on the direction of a single EMA."""

    ma_window: int

    def __post_init__(self):
        if self.ma_window < 2:
            raise ValueError("ma_window must be at least 2")

    def _calc_ma_slope_from_df(self, df: pd.DataFrame) -> pd.Series:
        ma = df["close"].ewm(span=self.ma_window, adjust=False, min_periods=self.ma_window).mean()
        return ma.pct_change(fill_method=None) * 100

    def decisions(self, df: pd.DataFrame) -> pd.Series:
        """Use elapsed time for smoothing; only a traded candle may emit a decision."""
        slope = self._calc_ma_slope_from_df(df)
        side = pd.Series("hold", index=df.index)
        side.loc[df["_actual_candle"] & (slope > 0)] = "buy"
        side.loc[df["_actual_candle"] & (slope < 0)] = "sell"
        return side
