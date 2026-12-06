"""Автоматические проверки требований ЛР-5 (вариант 5, p95 < 75 мс).

Читает results/metrics.txt, который пишет checker внутри стенда.
Запуск:  python tests/check_requirements.py   (или pytest tests/)
"""

import os

RESULTS = os.path.join(os.path.dirname(__file__), "..", "results", "metrics.txt")
REQUIRED_P95 = 75.0  # вариант 5


def load_metrics():
    assert os.path.exists(RESULTS), (
        "results/metrics.txt не найден — сначала запустите стенд "
        "(docker compose up) и подождите 2-3 минуты"
    )
    metrics = {}
    with open(RESULTS) as f:
        for line in f:
            if "=" in line and not line.startswith("#"):
                k, v = line.strip().split("=", 1)
                metrics[k] = v
    return metrics


def test_latency_requirement():
    """Уникальное требование: p95 < 75 мс (вариант 5)."""
    m = load_metrics()
    p95 = float(m["MEASURED_P95_LATENCY"])
    n = int(m["PREDICTIONS_COUNT"])
    assert n >= 1000, f"мало замеров ({n}), дайте стенду поработать"
    assert p95 < REQUIRED_P95, f"p95={p95:.2f} мс > {REQUIRED_P95} мс"


def test_late_data_handling():
    """Late-arriving данные обрабатываются (side output late-data не пуст)."""
    m = load_metrics()
    assert m["LATE_DATA_HANDLED"] == "True", "late-данные не дошли до side output"
    assert int(m["LATE_DATA_COUNT"]) > 0


def test_exactly_once():
    """Нет дублей tx_id в предиктах (идемпотентность / exactly-once)."""
    m = load_metrics()
    assert int(m["DUPLICATE_COUNT"]) == 0, f"дубликаты: {m['DUPLICATE_COUNT']}"


def test_pipeline_alive():
    """Поток жив: предикты идут, алерты срабатывают."""
    m = load_metrics()
    assert int(m["PREDICTIONS_COUNT"]) > 0
    assert int(m["ALERTS_COUNT"]) > 0, "fraud-алерты не срабатывают"


if __name__ == "__main__":
    for name, fn in sorted({k: v for k, v in globals().items() if k.startswith("test_")}.items()):
        fn()
        print(f"PASS {name}")
    print("Все проверки пройдены")
