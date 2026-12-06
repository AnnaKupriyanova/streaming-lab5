"""Checker: замер end-to-end латентности, дрейфа (PSI) и exactly-once.

Читает топики predictions / late-data / fraud-alerts / dlq-transactions,
сопоставляет sent_ts из Redis с временем предикта и публикует:
  - метрики Prometheus на :8000 (p50/p95/p99, PSI, дубликаты, late);
  - сводку ## METRICS ## в /results/metrics.txt (читается автотестами);
  - сырые латентности в /results/latencies.csv.

PSI дрейфа считает генератор (ключ drift:psi в Redis) — так checker
не нагружается чтением высокочастотного топика transactions.
"""

import json
import os
import time
import urllib.request
from collections import deque

import numpy as np
import redis as redis_lib
from kafka import KafkaConsumer
from prometheus_client import Gauge, start_http_server

KAFKA = os.environ.get("KAFKA", "kafka:9092")
REDIS_HOST, REDIS_PORT = os.environ.get("REDIS", "redis:6379").split(":")
REQUIRED_P95 = float(os.environ.get("REQUIRED_P95_MS", "75"))
JM_REST = os.environ.get("JM_REST", "http://jobmanager:8081")
RESULTS = "/results"

g_p50 = Gauge("e2e_latency_p50_ms", "End-to-end latency p50, ms")
g_p95 = Gauge("e2e_latency_p95_ms", "End-to-end latency p95, ms")
g_p99 = Gauge("e2e_latency_p99_ms", "End-to-end latency p99, ms")
g_psi = Gauge("data_drift_psi", "PSI between reference and current amount window")
g_dups = Gauge("duplicate_predictions_total", "Duplicated tx_id predictions (exactly-once check)")
g_late = Gauge("late_events_total", "Events routed to late-data side output")
g_alerts = Gauge("fraud_alerts_total", "Fraud alerts produced")
g_dlq = Gauge("dlq_events_total", "Events routed to DLQ")
g_preds = Gauge("predictions_total", "Predictions consumed")
g_ckpt = Gauge("flink_checkpoint_duration_ms", "Last completed checkpoint duration")
g_proc_p50 = Gauge("proc_latency_p50_ms", "Send-to-processed latency p50, ms")
g_proc_p95 = Gauge("proc_latency_p95_ms", "Send-to-processed latency p95, ms")


def psi(expected, actual, bins=10):
    breakpoints = np.quantile(expected, np.linspace(0, 1, bins + 1))
    breakpoints = np.unique(breakpoints)
    e = np.histogram(expected, breakpoints)[0] / max(len(expected), 1)
    a = np.histogram(actual, breakpoints)[0] / max(len(actual), 1)
    e, a = np.clip(e, 1e-6, None), np.clip(a, 1e-6, None)
    return float(np.sum((a - e) * np.log(a / e)))


def get_checkpoint_ms():
    """Длительность последнего завершённого чекпоинта через REST Flink."""
    try:
        with urllib.request.urlopen(f"{JM_REST}/jobs", timeout=3) as r:
            jobs = json.load(r)["jobs"]
        running = [j for j in jobs if j["status"] == "RUNNING"]
        if not running:
            return None
        with urllib.request.urlopen(f"{JM_REST}/jobs/{running[0]['id']}/checkpoints", timeout=3) as r:
            stats = json.load(r)
        latest = (stats.get("latest") or {}).get("completed")
        if latest and latest.get("duration") is not None:
            return latest["duration"]
        return stats["summary"]["end_to_end_duration"]["avg"]
    except Exception:
        return None


def main():
    os.makedirs(RESULTS, exist_ok=True)
    r = redis_lib.Redis(host=REDIS_HOST, port=int(REDIS_PORT), decode_responses=True)

    consumer = None
    while consumer is None:
        try:
            consumer = KafkaConsumer(
                "predictions", "late-data", "fraud-alerts", "dlq-transactions",
                bootstrap_servers=KAFKA,
                group_id="checker",
                auto_offset_reset="earliest",
                value_deserializer=lambda v: v.decode("utf-8"),
            )
        except Exception as e:
            print(f"[checker] waiting for kafka... {e}", flush=True)
            time.sleep(2)

    start_http_server(8000)
    print("[checker] started, metrics on :8000", flush=True)

    latencies = deque(maxlen=20000)
    proc_latencies = deque(maxlen=20000)
    seen_tx = set()
    duplicates = 0
    late_count = alerts = dlq = preds = 0
    current_psi = 0.0

    with open(f"{RESULTS}/latencies.csv", "w") as f:
        f.write("tx_id,latency_ms\n")

    last_dump = time.time()
    f_csv = open(f"{RESULTS}/latencies.csv", "a", buffering=8192)
    while True:
        records = consumer.poll(timeout_ms=500, max_records=10000)
        pred_msgs = []
        for tp, msgs in records.items():
            for msg in msgs:
                now_ms = int(time.time() * 1000)
                try:
                    data = json.loads(msg.value)
                except Exception:
                    continue

                if msg.topic == "predictions":
                    # e2e: момент получения предикта checker'ом минус sent_ts.
                    # NB: msg.timestamp у sink-записей Flink равен event_time
                    # (Flink прокидывает timestamp события), поэтому для
                    # "времени появления предикта" используем время чтения.
                    pred_msgs.append((now_ms, data))
                elif msg.topic == "late-data":
                    late_count += 1
                elif msg.topic == "fraud-alerts":
                    alerts += 1
                elif msg.topic == "dlq-transactions":
                    dlq += 1

        if pred_msgs:
            # батчевое чтение sent_ts из Redis — один round-trip на пачку
            keys = [f"sent:{d.get('tx_id')}" for _, d in pred_msgs]
            sent_vals = r.mget(keys)
            for (now_ms, data), sent in zip(pred_msgs, sent_vals):
                preds += 1
                tx_id = data.get("tx_id")
                if tx_id in seen_tx:
                    duplicates += 1
                    continue
                seen_tx.add(tx_id)
                if sent:
                    lat = now_ms - int(sent)
                    latencies.append(lat)
                    f_csv.write(f"{tx_id},{lat}\n")
                    if data.get("proc_time"):
                        # задержка «отправка -> обработано во Flink» (без hop'а к checker'у)
                        proc_latencies.append(int(data["proc_time"]) - int(sent))

        # PSI считает генератор (он знает распределение отправленных amount)
        psi_val = r.get("drift:psi")
        if psi_val is not None:
            current_psi = float(psi_val)

        if time.time() - last_dump > 10:
            last_dump = time.time()
            f_csv.flush()
            if latencies:
                arr = np.array(latencies)
                p50, p95, p99 = (float(np.percentile(arr, q)) for q in (50, 95, 99))
                g_p50.set(p50); g_p95.set(p95); g_p99.set(p99)
            else:
                p50 = p95 = p99 = float("nan")
            proc_p50 = proc_p95 = float("nan")
            if proc_latencies:
                parr = np.array(proc_latencies)
                proc_p50, proc_p95 = float(np.percentile(parr, 50)), float(np.percentile(parr, 95))
                g_proc_p50.set(proc_p50); g_proc_p95.set(proc_p95)
            g_psi.set(current_psi)
            g_dups.set(duplicates)
            g_late.set(late_count)
            g_alerts.set(alerts)
            g_dlq.set(dlq)
            g_preds.set(preds)
            ckpt = get_checkpoint_ms()
            if ckpt is not None:
                g_ckpt.set(ckpt)

            with open(f"{RESULTS}/metrics.txt", "w") as f:
                f.write("## METRICS ##\n")
                f.write(f"REQUIRED_LATENCY={REQUIRED_P95}\n")
                f.write(f"MEASURED_P50_LATENCY={p50:.2f}\n")
                f.write(f"MEASURED_P95_LATENCY={p95:.2f}\n")
                f.write(f"MEASURED_P99_LATENCY={p99:.2f}\n")
                f.write(f"LATE_DATA_HANDLED={late_count > 0}\n")
                f.write(f"LATE_DATA_COUNT={late_count}\n")
                f.write(f"PREDICTIONS_COUNT={preds}\n")
                f.write(f"ALERTS_COUNT={alerts}\n")
                f.write(f"DLQ_COUNT={dlq}\n")
                f.write(f"DUPLICATE_COUNT={duplicates}\n")
                f.write(f"CHECKPOINT_DURATION_SEC={(ckpt or 0) / 1000:.2f}\n")
                f.write(f"PROC_P50_LATENCY={proc_p50:.2f}\n")
                f.write(f"PROC_P95_LATENCY={proc_p95:.2f}\n")
                f.write(f"DATA_DRIFT_SCORE={current_psi:.4f}\n")
            print(f"[checker] preds={preds} p95={p95:.1f}ms dups={duplicates} "
                  f"late={late_count} psi={current_psi:.3f}", flush=True)


if __name__ == "__main__":
    main()
