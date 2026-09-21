from datetime import datetime, timezone, timedelta

import numpy as np

KST = timezone(timedelta(hours=9))


def native_map(raw):
    result = {}
    for row in raw:
        at = datetime.fromisoformat(row["candle_date_time_kst"]).replace(tzinfo=KST).timestamp()
        prices = [row[key] for key in ("opening_price", "high_price", "low_price", "trade_price")]
        volume = row["candle_acc_trade_volume"]
        if not np.isfinite(prices + [volume]).all() or min(prices) <= 0 or volume < 0:
            raise ValueError("invalid native candle")
        if prices[2] > min(prices[0],prices[3]) or prices[1] < max(prices[0],prices[3]):
            raise ValueError("invalid OHLC geometry")
        result[at] = row
    return result


def context_at(candles, end, length=36):
    stamps = [end - (length-i)*300 for i in range(length)]
    if any(at not in candles for at in stamps):
        raise ValueError("native history gap")
    rows = [candles[at] for at in stamps]
    return np.asarray([r["trade_price"] for r in rows], dtype=np.float32), np.asarray(
        [r["candle_acc_trade_volume"] for r in rows], dtype=np.float32)


def forecast_metrics(rows, forecasts):
    result = {}
    for minutes, step in ((15,2),(30,5),(60,11)):
        observed = [(i,r["outcomes"][str(minutes)]) for i,r in enumerate(rows)
                    if r["outcomes"].get(str(minutes),{}).get("status") == "observed"]
        idx = [i for i,_ in observed]
        actual = np.asarray([o["return_pct"] for _,o in observed])
        reference = np.asarray([rows[i]["payload"]["reference_price"] for i in idx])
        point = np.asarray([forecasts[i]["forecast"][step] for i in idx])
        pred = (point/reference-1)*100
        bands = np.asarray([forecasts[i]["quantiles"][step] for i in idx])[:,[0,8]]
        returns = (bands/reference[:,None]-1)*100
        result[str(minutes)] = dict(states=len(idx), independent_campaigns=1,
            mae_pp=float(np.mean(np.abs(pred-actual))), zero_mae_pp=float(np.mean(np.abs(actual))),
            mean_forecast_pct=float(pred.mean()), mean_actual_pct=float(actual.mean()),
            negative_forecasts=int((pred<0).sum()), negative_outcomes=int((actual<0).sum()),
            direction_accuracy_including_flat=float(np.mean(np.sign(pred)==np.sign(actual))),
            interval80_coverage=float(np.mean((actual>=returns[:,0])&(actual<=returns[:,1]))),
            interval80_width_pp=float(np.mean(returns[:,1]-returns[:,0])))
    return result
