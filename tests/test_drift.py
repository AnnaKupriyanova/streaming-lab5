"""Проверка детекции data drift: PSI должен превысить 0.2 после включения дрейфа.

Валидна после DRIFT_AFTER_SEC секунд работы генератора (по умолчанию 240 c).
"""

import os

from check_requirements import load_metrics

DRIFT_CHECK_ENABLED = os.environ.get("DRIFT_CHECK", "0") == "1"


def test_drift_detected():
    if not DRIFT_CHECK_ENABLED:
        return  # пропускаем, пока дрейф не включён (DRIFT_CHECK=1)
    m = load_metrics()
    psi = float(m["DATA_DRIFT_SCORE"])
    assert psi > 0.2, f"PSI={psi:.4f} <= 0.2 — дрейф не обнаружен"
