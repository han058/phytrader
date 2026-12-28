"""Historical data stitching and price-path diagnostics."""
from datetime import datetime
from typing import List, Optional

import pandas as pd


class SignalVerifier:
    def _merge_ohlcv_chunks(self, frames: List[Optional[pd.DataFrame]]) -> Optional[pd.DataFrame]:
        valid = [df for df in frames if df is not None and len(df) > 0]
        if not valid:
            return None
        out = pd.concat(valid).sort_index(kind="stable")
        out = out[~out.index.duplicated(keep='last')]
        return out

    def get_path_drawdown_pct(
        self,
        day_df: Optional[pd.DataFrame],
        entry_time: datetime,
        exit_time: Optional[datetime],
        entry_price: float
    ) -> Optional[float]:
        """Measure lows in [entry open, exit open); the exit candle low is future data."""
        if day_df is None or len(day_df) == 0 or exit_time is None or entry_price <= 0:
            return None
        path_df = day_df[(day_df.index >= entry_time) & (day_df.index < exit_time)]
        if len(path_df) == 0:
            return None
        min_low = float(path_df["low"].min())
        return min(0.0, ((min_low - entry_price) / entry_price) * 100.0)
