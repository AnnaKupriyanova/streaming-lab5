"""Обучение fraud-модели на реальном датасете и экспорт в ONNX.

Данные: /data/events_sample.csv — срез реального датасета
eCommerce behavior data from multi category store (REES46 / Kaggle),
подготовленный скриптом data/prepare_dataset.py.

Разметка: событие помечается мошенническим, если его сумма в FRAUD_MIN_RATIO
и более раз превышает медиану истории пользователя (аномальный всплеск) —
тот же тип аномалии, который генератор нагрузки вносит в поток
(умножение суммы на 8..30 для 5% пользователей).

Модель версионируется файлом models/model_version.json
(аналог Model Registry / MLflow run для локального стенда; MLflow — опционально).
"""

import csv
import json
import os
import sys
import time
from collections import defaultdict, deque

import numpy as np

sys.path.insert(0, "/opt/flink/jobs")  # features.py — единый код признаков
from features import build_features, NUM_FEATURES  # noqa: E402

from sklearn.linear_model import LogisticRegression  # noqa: E402
from sklearn.metrics import roc_auc_score  # noqa: E402
from skl2onnx import convert_sklearn  # noqa: E402
from skl2onnx.common.data_types import FloatTensorType  # noqa: E402

DATASET_PATH = os.environ.get("DATASET_PATH", "/data/events_sample.csv")
MODELS_DIR = "/opt/flink/models"
MODEL_VERSION = "fraud.onnx:v2"
FRAUD_MIN_RATIO = 8.0   # согласовано с FRAUD_MULT генератора (8..30)
MIN_HISTORY = 3         # минимум событий в истории для разметки аномалии
MAX_SAMPLES = 100_000   # ограничение размера обучающей выборки


def load_train_data(path):
    """Реплей датасета во времени -> (X, y) через тот же build_features()."""
    X, y = [], []
    history = defaultdict(lambda: deque(maxlen=10))
    reference_amounts = []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            amount = float(row["price"])
            user_id = row["user_id"]
            hist = list(history[user_id])

            feats = build_features(amount, hist)
            # разметка аномалии: всплеск суммы относительно медианы истории
            fraud = 0
            if len(hist) >= MIN_HISTORY:
                med = float(np.median(hist))
                if med > 0 and amount >= FRAUD_MIN_RATIO * med:
                    fraud = 1

            X.append(feats)
            y.append(fraud)
            history[user_id].append(amount)
            reference_amounts.append(amount)
            if len(X) >= MAX_SAMPLES:
                break
    return (np.array(X, dtype=np.float32), np.array(y),
            np.array(reference_amounts, dtype=np.float32))


def main():
    os.makedirs(MODELS_DIR, exist_ok=True)

    X, y, reference_amounts = load_train_data(DATASET_PATH)
    print(f"[train] dataset: {len(X)} samples, "
          f"fraud={int(y.sum())} ({y.mean():.2%})", flush=True)

    model = LogisticRegression(max_iter=1000, class_weight="balanced").fit(X, y)
    auc = roc_auc_score(y, model.predict_proba(X)[:, 1])

    initial_type = [("input", FloatTensorType([None, NUM_FEATURES]))]
    onnx_model = convert_sklearn(
        model, initial_types=initial_type, options={"zipmap": False}
    )
    with open(os.path.join(MODELS_DIR, "fraud.onnx"), "wb") as f:
        f.write(onnx_model.SerializeToString())

    # версия модели (аналог записи в Model Registry)
    with open(os.path.join(MODELS_DIR, "model_version.json"), "w") as f:
        json.dump({
            "model_version": MODEL_VERSION,
            "framework": "sklearn.LogisticRegression -> ONNX",
            "features": ["amount", "velocity", "avg_amount", "amount_ratio"],
            "dataset": "eCommerce behavior data from multi category store "
                       "(REES46/Kaggle), срез 2019-11-01, replay",
            "label": f"amount >= {FRAUD_MIN_RATIO}x median(user history)",
            "metrics": {"auc": round(float(auc), 4)},
            "trained_at": int(time.time()),
        }, f, indent=2)

    # референсное распределение amount для PSI-мониторинга дрейфа
    np.save(os.path.join(MODELS_DIR, "reference_amounts.npy"), reference_amounts)

    print(f"[train] model exported, AUC={auc:.4f}, version={MODEL_VERSION}", flush=True)


if __name__ == "__main__":
    main()
