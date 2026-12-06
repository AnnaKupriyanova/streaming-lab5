"""Единый код расчёта признаков.

Один и тот же файл используется:
  * offline  — в model_server/train_export.py при обучении модели;
  * online   — во Flink-джобе flink/jobs/fraud_detection.py при инференсе.

Это устраняет train/serve skew по построению: признаки считаются
одной и той же функцией build_features().

Признаки (порядок фиксирован — совпадает с обучением модели):
  1. amount        — сумма текущей транзакции
  2. velocity      — число транзакций пользователя в истории (последние 10)
  3. avg_amount    — средняя сумма по истории (последние 10)
  4. amount_ratio  — amount / avg_amount (аномальный всплеск)
"""

FEATURE_NAMES = ["amount", "velocity", "avg_amount", "amount_ratio"]
NUM_FEATURES = len(FEATURE_NAMES)


def build_features(amount: float, history_amounts) -> list:
    """Признаки из суммы текущей транзакции и истории пользователя.

    history_amounts — список сумм прошлых транзакций пользователя
    (без текущей), не более 10 последних.
    """
    hist = [float(a) for a in history_amounts if a is not None]
    velocity = float(len(hist))
    avg_amount = sum(hist) / len(hist) if hist else 0.0
    amount_ratio = (float(amount) / avg_amount) if avg_amount > 0 else 1.0
    return [float(amount), velocity, float(avg_amount), float(amount_ratio)]
