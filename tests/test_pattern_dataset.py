import pandas as pd
import pytest

from auto_runner import demo_candles
from pattern_dataset_builder import extract_records
from train_pattern_model import build_dataset, split_time, train_and_eval


def test_target_bar_can_only_change_label_and_return():
    candles = demo_candles()
    before = extract_records("KRW-DEMO", candles, 0.0)[-1]
    candles.loc[candles.index[-1], ["close", "low"]] = 90
    after = extract_records("KRW-DEMO", candles, 0.0)[-1]
    assert {key for key in before if before[key] != after[key]} == {"label", "gain_pct"}


def test_mixed_ticker_boundary_is_strict_and_unlagged_features_fail(tmp_path):
    candles = demo_candles()
    samples = pd.DataFrame(extract_records("KRW-DEMO", candles, 0.0))
    both = pd.concat([samples, samples.assign(ticker="KRW-X")])
    train, test = split_time(both, 0.33)
    assert train.timestamp.max() < test.timestamp.min()
    with pytest.raises(ValueError, match="lagged"):
        build_dataset(samples.assign(curr_body_pct=0.1), ["ticker", "timestamp", "label", "gain_pct"])
    metrics = train_and_eval(both, 0.33, 0.25, tmp_path / "demo.pkl", {"n_estimators": 2}, "hgb")
    assert metrics["support"] == len(test)
