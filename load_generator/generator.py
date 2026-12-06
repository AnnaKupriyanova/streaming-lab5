"""Генератор нагрузки: реплей реального датасета -> Kafka + Feature Store (Redis).

Источник событий: data/events_sample.csv — срез реального датасета
eCommerce behavior data from multi category store (REES46 / Kaggle),
подготовленный скриптом data/prepare_dataset.py.

Режим работы — replay: реальные события (price -> amount, user_id, event_type)
проигрываются в топик transactions с темпом RATE событий/сек, по кругу.

Поверх реальных данных накладываются управляемые эффекты для тестирования:
- 5% пользователей датасета — «мошенники»: с вероятностью 30% сумма их
  события умножается на 8..30 (аномальный всплеск -> алерты модели);
- 1% событий — late-arriving (event_time на 30 c в прошлом, ловится
  allowedLateness), 0.2% — сильно опоздавшие (event_time -10 мин,
  уходят в side output late-data);
- через DRIFT_AFTER_SEC секунд включается data drift: amount x5
  для половины пользователей (концептуальный сдвиг распределения);
- фиксируется sent_ts[tx_id] в Redis (для замера end-to-end латентности);
- история сумм пользователя пишется в Redis (Feature Store, последние 10);
- раз в ~10 с в Redis публикуется PSI (Population Stability Index)
  референсного окна против текущего — для checker'а.
"""

import csv
import json
import os
import random
import time
import uuid
from collections import deque

import numpy as np
import redis as redis_lib
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import KafkaError

KAFKA = os.environ.get("KAFKA", "kafka:9092")
REDIS_HOST, REDIS_PORT = os.environ.get("REDIS", "redis:6379").split(":")
RATE = float(os.environ.get("RATE", "200"))
DRIFT_AFTER_SEC = float(os.environ.get("DRIFT_AFTER_SEC", "240"))
DATASET_PATH = os.environ.get("DATASET_PATH", "/data/events_sample.csv")

TOPICS = ["transactions", "predictions", "fraud-alerts", "late-data",
          "dlq-transactions", "window-totals"]

FRAUD_USER_SHARE = 0.05   # доля пользователей датасета — «мошенники»
FRAUD_PROB = 0.3          # вероятность аномального всплеска у мошенника
FRAUD_MULT = (8.0, 30.0)  # диапазон множителя аномалии (согласован с обучением)
DRIFT_MULT = 5.0          # множитель дрейфа для половины пользователей


def psi(expected, actual, bins=10):
    """Population Stability Index между двумя окнами распределения."""
    breakpoints = np.unique(np.quantile(expected, np.linspace(0, 1, bins + 1)))
    e = np.histogram(expected, breakpoints)[0] / max(len(expected), 1)
    a = np.histogram(actual, breakpoints)[0] / max(len(actual), 1)
    e, a = np.clip(e, 1e-6, None), np.clip(a, 1e-6, None)
    return float(np.sum((a - e) * np.log(a / e)))


def wait_kafka():
    for i in range(60):
        try:
            admin = KafkaAdminClient(bootstrap_servers=KAFKA, client_id="init")
            for t in TOPICS:
                try:
                    admin.create_topics([NewTopic(t, num_partitions=1, replication_factor=1)])
                except Exception:
                    pass  # уже существует
            admin.close()
            print("[gen] kafka is ready", flush=True)
            return
        except KafkaError as e:
            print(f"[gen] waiting for kafka... {e}", flush=True)
            time.sleep(2)
    raise RuntimeError("kafka not available")


def load_events(path):
    """Читает срез датасета; возвращает список (user_id, price, event_type)."""
    events = []
    with open(path, newline="") as f:
        for row in csv.DictReader(f):
            events.append((row["user_id"], float(row["price"]), row["event_type"]))
    if not events:
        raise RuntimeError(f"dataset is empty: {path}")
    return events


def main():
    wait_kafka()
    r = redis_lib.Redis(host=REDIS_HOST, port=int(REDIS_PORT), decode_responses=True)
    producer = KafkaProducer(
        bootstrap_servers=KAFKA,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks=1,
        linger_ms=0,
    )

    events = load_events(DATASET_PATH)
    users = sorted({u for u, _, _ in events})
    # «мошенники» выбираются детерминированно — те же пользователи при рестарте
    fraud_users = {u for u in users if hash(u) % 1000 < FRAUD_USER_SHARE * 1000}
    print(f"[gen] dataset: {len(events)} events, {len(users)} users, "
          f"fraud_users={len(fraud_users)}", flush=True)

    reference_amounts, current_amounts = [], deque(maxlen=2000)
    last_psi = time.time()

    started = time.time()
    sent = 0
    idx = 0
    print(f"[gen] started, rate={RATE}/s, drift after {DRIFT_AFTER_SEC}s", flush=True)

    while True:
        loop_start = time.time()
        drift_on = (loop_start - started) > DRIFT_AFTER_SEC

        user_id, price, event_type = events[idx]
        idx = (idx + 1) % len(events)

        amount = price
        if user_id in fraud_users and random.random() < FRAUD_PROB:
            amount *= random.uniform(*FRAUD_MULT)  # мошеннический всплеск
        if drift_on and hash(user_id) % 2 == 0:
            amount *= DRIFT_MULT  # data drift

        now_ms = int(time.time() * 1000)
        roll = random.random()
        if roll < 0.002:
            event_time = now_ms - 600_000      # очень позднее -> side output
        elif roll < 0.012:
            event_time = now_ms - 30_000       # late-arriving -> allowedLateness
        else:
            event_time = now_ms

        tx = {
            "tx_id": uuid.uuid4().hex,
            "user_id": user_id,
            "amount": round(amount, 2),
            "event_type": event_type,
            "event_time": event_time,
        }

        # PSI-дрейф: референсное окно (первые 2000) vs текущее окно (последние 2000)
        if len(reference_amounts) < 2000:
            reference_amounts.append(tx["amount"])
        else:
            current_amounts.append(tx["amount"])

        pipe = r.pipeline()
        pipe.setex(f"sent:{tx['tx_id']}", 900, now_ms)          # для латентности
        pipe.lpush(f"tx:{user_id}", json.dumps({"amount": tx["amount"]}))
        pipe.ltrim(f"tx:{user_id}", 0, 9)                        # последние 10
        pipe.execute()

        producer.send("transactions", tx)
        sent += 1
        if sent % 2000 == 0:
            producer.flush()
            print(f"[gen] sent={sent} replay_idx={idx} "
                  f"drift={'on' if drift_on else 'off'}", flush=True)

        # раз в ~10 с публикуем PSI в Redis для checker'а
        if time.time() - last_psi > 10:
            last_psi = time.time()
            if len(reference_amounts) >= 1000 and len(current_amounts) >= 500:
                r.set("drift:psi", psi(np.array(reference_amounts),
                                       np.array(current_amounts)))

        # поддержание темпа RATE/сек
        sleep = 1.0 / RATE - (time.time() - loop_start)
        if sleep > 0:
            time.sleep(sleep)


if __name__ == "__main__":
    main()
