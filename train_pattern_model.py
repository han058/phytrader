"""Train the archival classification baseline from a local research CSV."""
import argparse
import json
import pickle
from pathlib import Path
from typing import Dict, List, Tuple

import numpy as np
import pandas as pd
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import average_precision_score, classification_report, precision_recall_curve, roc_auc_score

def load_data(csv_path: Path) -> pd.DataFrame:
    df = pd.read_csv(csv_path)
    df["timestamp"] = pd.to_datetime(df["timestamp"], utc=True)
    df = df.sort_values("timestamp")
    return df


def split_time(df: pd.DataFrame, test_ratio: float = 0.2) -> Tuple[pd.DataFrame, pd.DataFrame]:
    timestamps = df["timestamp"].drop_duplicates().sort_values()
    split_idx = int(len(timestamps) * (1 - test_ratio))
    if not 0 < split_idx < len(timestamps) or df["timestamp"].isna().any():
        raise ValueError("expected two nonempty periods with valid timestamps")
    boundary = timestamps.iloc[split_idx]
    return df[df["timestamp"] < boundary], df[df["timestamp"] >= boundary]


def build_dataset(df: pd.DataFrame, drop_cols: List[str]) -> Tuple[np.ndarray, np.ndarray, List[str]]:
    y = df["label"].astype(int).to_numpy()
    X_df = df.drop(columns=drop_cols, errors="ignore")
    if any(not name.startswith(("prev1_", "prev2_")) and not name.endswith("_prev1")
           for name in X_df.columns):
        raise ValueError("use only lagged features from pattern_dataset_builder")
    feature_names = list(X_df.columns)
    X = X_df.to_numpy()
    return X, y, feature_names


def precision_at_k(y_true: np.ndarray, scores: np.ndarray, k_ratio: float = 0.1) -> float:
    k = max(1, int(len(scores) * k_ratio))
    top_idx = np.argsort(scores)[-k:]
    return float(y_true[top_idx].mean())


def train_and_eval(
    df: pd.DataFrame,
    test_ratio: float,
    k_ratio: float,
    model_out: Path,
    params: Dict,
    model_type: str,
):
    drop_cols = ["label", "timestamp", "ticker", "gain_pct"]
    df_train, df_test = split_time(df, test_ratio=test_ratio)
    X_train, y_train, feature_names = build_dataset(df_train, drop_cols=drop_cols)
    X_test, y_test, _ = build_dataset(df_test, drop_cols=drop_cols)

    if any(set(y) != {0, 1} for y in (y_train, y_test)):
        raise ValueError("both labels are required in each period")
    if not 0 < k_ratio <= 1:
        raise ValueError("k_ratio must be in (0, 1]")

    if model_type == "lgbm":
        from lightgbm import LGBMClassifier
        model = LGBMClassifier(
            n_estimators=params.get("n_estimators", 400),
            learning_rate=params.get("learning_rate", 0.05),
            max_depth=params.get("max_depth", -1),
            num_leaves=params.get("num_leaves", 63),
            subsample=0.8,
            colsample_bytree=0.8,
            min_child_samples=params.get("min_child_samples", 20),
            reg_alpha=0.1,
            reg_lambda=1.0,
            objective="binary",
            class_weight="balanced",
            random_state=42,
            n_jobs=-1,
        )
    elif model_type == "xgb":
        from xgboost import XGBClassifier
        model = XGBClassifier(
            n_estimators=params.get("n_estimators", 400),
            learning_rate=params.get("learning_rate", 0.05),
            max_depth=params.get("max_depth", 6),
            subsample=0.8,
            colsample_bytree=0.8,
            min_child_weight=params.get("min_child_weight", 1.0),
            reg_alpha=0.1,
            reg_lambda=1.0,
            objective="binary:logistic",
            eval_metric="auc",
            tree_method="hist",
            n_jobs=-1,
            random_state=42,
            scale_pos_weight=(y_train == 0).sum() / (y_train == 1).sum(),
        )
    else:
        model = HistGradientBoostingClassifier(
            max_depth=params.get("max_depth", 6),
            max_leaf_nodes=params.get("max_leaf_nodes", 32),
            learning_rate=params.get("learning_rate", 0.05),
            max_iter=params.get("n_estimators", 300),
            min_samples_leaf=params.get("min_samples_leaf", 20),
            l2_regularization=0.0,
            random_state=42,
        )
    model.fit(X_train, y_train)
    proba = model.predict_proba(X_test)[:, 1]

    roc = roc_auc_score(y_test, proba)
    pr = average_precision_score(y_test, proba)
    p_at_k = precision_at_k(y_test, proba, k_ratio=k_ratio)

    report = classification_report(y_test, (proba > 0.5).astype(int), output_dict=True, zero_division=0)
    pr_curve = precision_recall_curve(y_test, proba)

    model_out.parent.mkdir(parents=True, exist_ok=True)
    with open(model_out, "wb") as f:
        pickle.dump({"model": model, "feature_names": feature_names, "model_type": model_type}, f)

    metrics = {
        "roc_auc": roc,
        "average_precision": pr,
        f"precision_at_{int(k_ratio*100)}pct": p_at_k,
        "support": len(y_test),
        "report": report,
        "pr_curve": {"precision": pr_curve[0].tolist(), "recall": pr_curve[1].tolist(), "thresholds": pr_curve[2].tolist()},
    }
    print(json.dumps(metrics, indent=2))
    return metrics


def main():
    parser = argparse.ArgumentParser(description="과거 캔들 기반 분류 예제")
    parser.add_argument("--data", type=str, default="pattern_samples_with_neg.csv", help="학습 데이터 CSV 경로")
    parser.add_argument("--model-out", type=str, default="models/pattern_model.pkl", help="저장할 모델 경로")
    parser.add_argument("--test-ratio", type=float, default=0.2, help="검증용 비율 (시간 순 분할)")
    parser.add_argument("--top-k", type=float, default=0.1, help="Precision@K에서 사용할 K 비율 (예: 0.1 = 상위 10%)")
    parser.add_argument("--model", type=str, default="hgb", choices=["lgbm", "xgb", "hgb"], help="모델 타입 선택")
    parser.add_argument("--n-estimators", type=int, default=300)
    parser.add_argument("--max-depth", type=int, default=6)
    parser.add_argument("--max-leaf-nodes", type=int, default=32)
    parser.add_argument("--learning-rate", type=float, default=0.05)
    parser.add_argument("--min-samples-leaf", type=int, default=20)
    parser.add_argument("--num-leaves", type=int, default=63, help="LGBM용 num_leaves")
    parser.add_argument("--min-child-samples", type=int, default=20, help="LGBM용 min_child_samples")
    parser.add_argument("--min-child-weight", type=float, default=1.0, help="XGB용 min_child_weight")
    args = parser.parse_args()

    params = {
        "n_estimators": args.n_estimators,
        "max_depth": args.max_depth,
        "max_leaf_nodes": args.max_leaf_nodes,
        "learning_rate": args.learning_rate,
        "min_samples_leaf": args.min_samples_leaf,
        "num_leaves": args.num_leaves,
        "min_child_samples": args.min_child_samples,
        "min_child_weight": args.min_child_weight,
    }

    df = load_data(Path(args.data))
    if "label" not in df.columns:
        raise ValueError("CSV에 label 컬럼이 없습니다. pattern_dataset_builder.py로 생성한 파일을 사용하세요.")

    train_and_eval(
        df=df,
        test_ratio=args.test_ratio,
        k_ratio=args.top_k,
        model_out=Path(args.model_out),
        params=params,
        model_type=args.model,
    )


if __name__ == "__main__":
    main()
