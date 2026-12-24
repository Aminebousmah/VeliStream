"""Train, calibrate and compare with two baselines anyone could code in a line."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

import joblib
import lightgbm as lgb
import numpy as np
import pandas as pd
from sklearn.isotonic import IsotonicRegression
from sklearn.metrics import average_precision_score, brier_score_loss, roc_auc_score

from forecast import features as ft
from forecast import history

# In order, never at random: neighbouring readings are almost identical
TRAIN_END = "2021-03-14 23:00:00"
VALID_END = "2021-03-26 23:00:00"
PARAMS = {
    "n_estimators": 600, "learning_rate": 0.06, "num_leaves": 63, "min_child_samples": 200,
    "subsample": 0.8, "subsample_freq": 1, "colsample_bytree": 0.8, "reg_lambda": 1.0,
    "random_state": 42, "verbose": -1,
}  # fmt: skip


def scores(y: np.ndarray, p: np.ndarray) -> dict[str, float]:
    return {
        "roc_auc": round(float(roc_auc_score(y, p)), 4),
        "pr_auc": round(float(average_precision_score(y, p)), 4),
        "brier": round(float(brier_score_loss(y, p)), 5),
    }


def alerts(y: np.ndarray, p: np.ndarray, budget: float = 0.02) -> dict[str, float]:
    """If only `budget` of the readings may raise an alert, how good are those alerts?"""
    count = max(int(len(p) * budget), 1)
    chosen = np.argsort(-p, kind="stable")[:count]
    return {
        "precision": round(float(y[chosen].mean()), 4),
        "recall": round(float(y[chosen].sum() / max(y.sum(), 1)), 4),
    }


def run(parquet: Path, reports: Path, artifacts: Path, sample: float, memory: str) -> dict:
    connection = history.connect(memory)
    ft.build(connection, parquet.as_posix(), TRAIN_END, sample)
    train = ft.load(connection, None, TRAIN_END)
    valid = ft.load(connection, TRAIN_END, VALID_END)
    test = ft.load(connection, VALID_END, None)
    connection.close()

    y = {name: f["empty_later"].to_numpy() for name, f in
         (("train", train), ("valid", valid), ("test", test))}  # fmt: skip
    model = lgb.LGBMClassifier(**PARAMS).fit(
        train[ft.FEATURES], y["train"],
        eval_set=[(valid[ft.FEATURES], y["valid"])], eval_metric="binary_logloss",
        callbacks=[lgb.early_stopping(40, verbose=False)],
    )  # fmt: skip
    raw_valid = model.predict_proba(valid[ft.FEATURES])[:, 1]
    calibrator = IsotonicRegression(out_of_bounds="clip", y_min=0, y_max=1)
    calibrator.fit(raw_valid, y["valid"])
    predicted = calibrator.predict(model.predict_proba(test[ft.FEATURES])[:, 1])

    # What one gets for free: how it is now, and how it usually is
    candidates = {
        "persistance": (test["bikes"] == 0).to_numpy(float),
        "profil_habituel": test["usual_empty_later"].fillna(y["train"].mean()).to_numpy(float),
        "moins_de_velos": 1 / (1 + test["bikes"].to_numpy(float)),
        "lightgbm": predicted,
    }
    # The useful question: among stations that still have bikes, which ones will run out?
    alive = (test["bikes"] > 0).to_numpy()
    result = {
        "rows": {"train": len(train), "valid": len(valid), "test": len(test)},
        "stations": int(test["station"].nunique()),
        "test_period": [str(test["read_at"].min()), str(test["read_at"].max())],
        "empty_rate_test": round(float(y["test"].mean()), 4),
        "empty_rate_test_among_non_empty": round(float(y["test"][alive].mean()), 4),
        "trees": int(model.best_iteration_ or PARAMS["n_estimators"]),
        "all": {n: {**scores(y["test"], p), **alerts(y["test"], p)}
                for n, p in candidates.items()},
        "still_has_bikes": {n: {**scores(y["test"][alive], p[alive]),
                                **alerts(y["test"][alive], p[alive])}
                            for n, p in candidates.items() if n != "persistance"},
    }  # fmt: skip
    reports.mkdir(parents=True, exist_ok=True)
    artifacts.mkdir(parents=True, exist_ok=True)
    (reports / "forecast_metrics.json").write_text(
        json.dumps(result, indent=2, ensure_ascii=False) + "\n", encoding="utf-8"
    )
    gain = pd.DataFrame(
        {"feature": ft.FEATURES, "gain": model.booster_.feature_importance("gain")}
    ).sort_values("gain", ascending=False)
    gain["gain"] = (gain["gain"] / gain["gain"].sum()).round(4)
    gain.to_csv(reports / "forecast_importance.csv", index=False)
    bins = pd.qcut(predicted, 20, duplicates="drop")
    table = pd.DataFrame({"bin": bins, "predicted": predicted, "observed": y["test"]})
    table.groupby("bin", observed=True).mean().round(4).to_csv(
        reports / "forecast_calibration.csv", index=False
    )
    joblib.dump({"model": model, "calibrator": calibrator}, artifacts / "empty_station.joblib")
    return result


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--data", type=Path, default=Path("data/history"))
    parser.add_argument("--sample", type=float, default=0.35, help="Share of the readings used.")
    parser.add_argument("--memory", default="2GB", help="Memory limit of DuckDB.")
    args = parser.parse_args()
    parquet = args.data / "stations.parquet"
    if not parquet.exists():
        count = history.to_parquet(history.download(args.data), parquet, args.memory)
        print(f"{count:,} relevés")
    result = run(parquet, Path("reports"), Path("artifacts"), args.sample, args.memory)
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
