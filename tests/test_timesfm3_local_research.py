from copy import deepcopy

import numpy as np
import pytest

from timesfm3_local_research import context_at, forecast_metrics, native_map


def candle(price=100.):
    return dict(trade_price=price, candle_acc_trade_volume=10.)


def test_context_excludes_forming_and_future_candles():
    candles = {i*300:candle(float(100+i)) for i in range(40)}
    first, volume = context_at(candles,36*300)
    changed = deepcopy(candles)
    for i in range(36,40):
        changed[i*300] = candle(1e9)
    second, _ = context_at(changed,36*300)
    np.testing.assert_array_equal(first,second)
    assert first.shape == volume.shape == (36,)
    assert first[-1] == 135


def test_context_refuses_missing_native_bar():
    candles = {i*300:candle() for i in range(36)}
    del candles[10*300]
    with pytest.raises(ValueError,match="history gap"):
        context_at(candles,36*300)


@pytest.mark.parametrize("value", [float("nan"),-1.])
def test_native_input_rejects_bad_close(value):
    row = dict(candle_date_time_kst="2026-09-20T13:30:00", opening_price=100.,
               high_price=100.,low_price=100.,trade_price=value,candle_acc_trade_volume=1.)
    with pytest.raises(ValueError,match="invalid"):
        native_map([row])


def test_horizons_use_third_sixth_and_twelfth_future_close():
    rows = [dict(payload=dict(reference_price=100.), outcomes={
        str(m):dict(status="observed",return_pct=float(step+1))
        for m,step in ((15,2),(30,5),(60,11))})]
    points = np.arange(101.,113.)
    quantiles = np.stack([points+offset for offset in range(-4,5)],axis=1)
    result = forecast_metrics(rows,[dict(forecast=points.tolist(),quantiles=quantiles.tolist())])
    for horizon,actual in ((15,3.),(30,6.),(60,12.)):
        value = result[str(horizon)]
        assert value["mae_pp"] == pytest.approx(0,abs=1e-10)
        assert value["mean_forecast_pct"] == pytest.approx(actual)
        assert value["zero_mae_pp"] == actual
        assert value["independent_campaigns"] == 1
        assert value["interval80_coverage"] == 1
        assert value["interval80_width_pp"] == pytest.approx(8.)
