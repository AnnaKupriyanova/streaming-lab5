"""Pytest-обёртки для проверок латентности и late-данных."""

from check_requirements import (  # noqa: F401
    test_latency_requirement,
    test_late_data_handling,
    test_exactly_once,
    test_pipeline_alive,
)
