"""Shared causal features and portable GRU inference for observation only."""
from __future__ import annotations

import hashlib
import json
from pathlib import Path

import numpy as np
import pandas as pd

SCHEMA = "holding-gru-shadow-v1"
SEQ_LEN = 36
FEATURES = (
    "ret1", "ret3", "ret12", "body", "range", "close_position",
    "atr12", "ma12_distance", "ma36_distance", "drawdown36", "rebound36",
    "rv12", "log_value_ratio12", "active12", "btc_ret1", "btc_ret3",
    "btc_ret12", "btc_rv12", "relative_btc12",
)
CONTEXT = (
    "net_profit", "peak_profit", "giveback", "log_holding_bars",
    "target_distance", "stop_distance", "group_a", "group_b",
)
TARGETS = ("return15", "return30", "return60", "mfe60", "mae60")
COHORTS = {
    "example_a": "group_a",
    "example_b": "group_b",
}


def kst(value):
    value = pd.Timestamp(value)
    return value.tz_convert("Asia/Seoul").tz_localize(None) if value.tzinfo else value


def epoch(value):
    return kst(value).tz_localize("Asia/Seoul").timestamp()


def from_epoch(value):
    return pd.Timestamp(value, unit="s", tz="UTC").tz_convert("Asia/Seoul").tz_localize(None)


def candles(raw):
    if raw is None or raw.empty:
        raise ValueError("missing_candles")
    frame = raw.copy()
    frame.index = pd.DatetimeIndex([kst(t) for t in frame.index])
    frame = frame.loc[~frame.index.duplicated(keep="last")].sort_index()
    if "value" not in frame and "trade_value" in frame:
        frame["value"] = frame["trade_value"]
    cols = ["open", "high", "low", "close", "volume", "value"]
    if not set(cols).issubset(frame.columns):
        raise ValueError("missing_candle_columns")
    frame = frame[cols].astype(float)
    if (not np.isfinite(frame.to_numpy()).all()
            or (frame[["open", "high", "low", "close"]] <= 0).any().any()
            or (frame[["volume", "value"]] < 0).any().any()
            or (frame.low > frame[["open", "close"]].min(axis=1)).any()
            or (frame.high < frame[["open", "close"]].max(axis=1)).any()):
        raise ValueError("invalid_candles")
    return frame


def feature_frame(frame, btc):
    """All operations are backward looking. Callers enforce contiguous windows."""
    c = frame.close
    prev = c.shift(1)
    tr = pd.concat([frame.high-frame.low, (frame.high-prev).abs(),
                    (frame.low-prev).abs()], axis=1).max(axis=1)
    f = pd.DataFrame(index=frame.index)
    for n in (1, 3, 12):
        f[f"ret{n}"] = np.log(c/c.shift(n))*100
    f["body"] = np.log(c/frame.open)*100
    f["range"] = np.log(frame.high/frame.low)*100
    f["close_position"] = ((c-frame.low)/(frame.high-frame.low).replace(0, np.nan)).fillna(.5)
    f["atr12"] = tr.rolling(12).mean()/c*100
    f["ma12_distance"] = (c/c.rolling(12).mean()-1)*100
    f["ma36_distance"] = (c/c.rolling(36).mean()-1)*100
    f["drawdown36"] = (c/c.rolling(36).max()-1)*100
    f["rebound36"] = (c/c.rolling(36).min()-1)*100
    f["rv12"] = f.ret1.rolling(12).std(ddof=0)
    f["log_value_ratio12"] = np.log((frame.value+1)/(frame.value.rolling(12).median()+1))
    f["active12"] = (frame.value > 0).rolling(12).mean()
    b = pd.DataFrame(index=btc.index)
    for n in (1, 3, 12):
        b[f"btc_ret{n}"] = np.log(btc.close/btc.close.shift(n))*100
    b["btc_rv12"] = b.btc_ret1.rolling(12).std(ddof=0)
    f = f.join(b)
    f["relative_btc12"] = f.ret12-f.btc_ret12
    return f[list(FEATURES)].replace([np.inf, -np.inf], np.nan)


def sequence(raw, btc_raw, bar_end):
    bar_end = kst(bar_end)
    required = pd.date_range(end=bar_end-pd.Timedelta(minutes=5), periods=72, freq="5min")
    # Drop forming/future bars before validating so their values cannot affect inference.
    raw = raw.loc[pd.DatetimeIndex([kst(t) for t in raw.index]) < bar_end]
    btc_raw = btc_raw.loc[pd.DatetimeIndex([kst(t) for t in btc_raw.index]) < bar_end]
    frame, btc = candles(raw), candles(btc_raw)
    if not required.isin(frame.index).all() or not required.isin(btc.index).all():
        raise ValueError("history_gap")
    frame, btc = frame.loc[required], btc.loc[required]
    x = feature_frame(frame, btc).tail(SEQ_LEN).to_numpy(dtype=np.float32)
    if x.shape != (SEQ_LEN, len(FEATURES)) or not np.isfinite(x).all():
        raise ValueError("invalid_features")
    return x, float(frame.close.iloc[-1])


def position_context(snapshot, reference_price, at):
    cohort = snapshot["cohort"]
    if cohort not in {"group_a", "group_b"}:
        raise ValueError("unsupported_signal")
    entry, target, stop = [float(snapshot[k]) for k in ("entry_price", "target_price", "stop_price")]
    fee = float(snapshot.get("fee_rate", .0005))
    peak = float(snapshot["highest_price"])
    holding = (float(at)-float(snapshot["entry_ts"]))/300
    if (not np.isfinite([entry, target, stop, peak, fee, holding, reference_price]).all()
            or min(entry, target, stop, peak, reference_price) <= 0
            or holding < 0 or not 0 <= fee < .01 or stop >= entry or target <= entry):
        raise ValueError("invalid_position_context")
    net = (reference_price*(1-fee)/(entry*(1+fee))-1)*100
    peak_net = (max(peak, reference_price)*(1-fee)/(entry*(1+fee))-1)*100
    return np.asarray([
        net, peak_net, peak_net-net, np.log1p(holding),
        (target/reference_price-1)*100, (reference_price/stop-1)*100,
        float(cohort == "group_a"), float(cohort == "group_b"),
    ], dtype=np.float32)


def sigmoid(x):
    return 1/(1+np.exp(-np.clip(x, -60, 60)))


class PortableGRU:
    """NumPy implementation of a single-layer PyTorch GRU; parity-tested at export."""

    def __init__(self, directory):
        directory = Path(directory)
        self.manifest = json.loads((directory/"manifest.json").read_text())
        m = self.manifest
        if (m.get("schema") != SCHEMA or m.get("features") != list(FEATURES)
                or m.get("context") != list(CONTEXT) or m.get("targets") != list(TARGETS)
                or m.get("sequence_length") != SEQ_LEN or m.get("mode") != "shadow_only"):
            raise ValueError("incompatible_model_schema")
        path = directory/"weights.npz"
        if hashlib.sha256(path.read_bytes()).hexdigest() != m["sha256"]:
            raise ValueError("model_checksum_mismatch")
        with np.load(path, allow_pickle=False) as archive:
            self.w = {name: archive[name] for name in archive.files}
        if not all(np.isfinite(value).all() for value in self.w.values()):
            raise ValueError("invalid_model_weights")
        for name in ("x_std", "c_std", "y_std"):
            if (self.w[name] <= 0).any():
                raise ValueError("invalid_normalization")
        self.version = str(m["model_version"])

    def predict(self, x, context):
        x = np.asarray(x, dtype=np.float32)
        context = np.asarray(context, dtype=np.float32)
        if x.shape != (SEQ_LEN, len(FEATURES)) or context.shape != (len(CONTEXT),):
            raise ValueError("invalid_input_shape")
        if not np.isfinite(x).all() or not np.isfinite(context).all():
            raise ValueError("nonfinite_input")
        w = self.w
        z = (x-w["x_mean"])/w["x_std"]
        c = (context-w["c_mean"])/w["c_std"]
        clipped = float((np.abs(z) > 8).mean())
        h = np.zeros(w["gru.weight_hh_l0"].shape[1], dtype=np.float32)
        for row in np.clip(z, -8, 8):
            i = w["gru.weight_ih_l0"] @ row+w["gru.bias_ih_l0"]
            s = w["gru.weight_hh_l0"] @ h+w["gru.bias_hh_l0"]
            ir, iz, inn = np.split(i, 3)
            hr, hz, hn = np.split(s, 3)
            r, gate = sigmoid(ir+hr), sigmoid(iz+hz)
            n = np.tanh(inn+r*hn)
            h = (1-gate)*n+gate*h
        joined = np.concatenate([h, np.clip(c, -8, 8)])
        hidden = np.maximum(w["head.0.weight"] @ joined+w["head.0.bias"], 0)
        point = (w["head.2.weight"] @ hidden+w["head.2.bias"])*w["y_std"]+w["y_mean"]
        if not np.isfinite(point).all():
            raise ValueError("nonfinite_prediction")
        return {
            "point_pct": dict(zip(TARGETS, map(float, point))),
            "residual_band80_pct": {
                name: [float(point[i]+w["residual_q10"][i]), float(point[i]+w["residual_q90"][i])]
                for i, name in enumerate(TARGETS)
            },
            "input_clipped_fraction": clipped,
            "context_clipped_fraction": float((np.abs(c) > 8).mean()),
            "model_version": self.version,
            "scope": "historical_position_replay_unvalidated_live",
            "first_touch_probability": None,
        }
