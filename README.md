# Лабораторная работа №5 - Проектирование систем потоковой обработки данных

## Вариант

| Параметр | Значение |
|---|---|
| Последняя цифра зачётки | **5** |
| Датасет | №5 из ЛР-1 — [eCommerce behavior data from multi category store](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store) |
| Бизнес-сценарий | **Fraud Detection** — детекция мошеннических транзакций |
| Уникальное требование к задержке | **p95 < 75 мс** (end-to-end: Kafka → инференс → предикт) |
| Технология | **Apache Flink (PyFlink)** — true streaming, т.к. p95 < 75 мс недостижим для micro-batch |

## Архитектура

```
load-generator ──► Kafka (KRaft) ──► Flink (PyFlink) ──► Kafka (predictions / fraud-alerts /
      │                   ▲            │  ├─ state (ValueState + TTL)      late-data / dlq)
      │                   │            │  ├─ ONNX-инференс (fraud.onnx:v2)
      └──► Redis ◄────────┘            │  └─ окна 1 мин + allowedLateness
        (Feature Store,                │     + side output для late-данных
         sent_ts для латентности)      ▼
                                  checker (p50/p95/p99, PSI-дрейф, дедупликация)
                                       │
                                  Prometheus ◄── Flink metrics (JM/TM :9250)
                                       │
                                  Grafana :3000 (3 панели) + алерты
```


### UI

| Сервис | URL |
|---|---|
| Flink Web UI | http://localhost:8081 |
| Grafana (anonymous admin) | http://localhost:3000 → dashboard «Streaming Fraud Detection» |
| Prometheus | http://localhost:9090 |
| Метрики checker | http://localhost:8000/metrics |


## Структура репозитория

```
streaming-lab5/
├── README.md
├── REPORT.md                  
├── docker-compose.yml
├── requirements.txt
├── flink/
│   ├── Dockerfile             # Flink 1.17 + Python + PyFlink + ONNX Runtime
│   ├── conf/flink-conf.yaml   # checkpointing, restart strategy, Prometheus reporter
│   └── jobs/
│       ├── fraud_detection.py # основной стриминг-джоб
│       ├── features.py        # ЕДИНЫЙ код признаков (offline=online, без train/serve skew)
│       └── submit.sh
├── data/
│   └── prepare_dataset.py     # срез реального датасета (REES46/Kaggle -> events_sample.csv)
├── model_server/
│   └── train_export.py        # обучение на реальных данных + экспорт ONNX + версия модели
├── load_generator/
│   ├── Dockerfile
│   ├── generator.py           # replay датасета + late-данные + дрейф
│   └── checker.py             # p50/p95/p99, PSI, дедупликация, ## METRICS ##
├── monitoring/
│   ├── prometheus/{prometheus.yml, alerts.yml}
│   └── grafana/               # datasource + дашборд (3 панели)
├── tests/
│   ├── check_requirements.py
│   ├── test_latency.py / test_late_data.py / test_drift.py
│   └── fault_tolerance.sh
├── models/                    # fraud.onnx + model_version.json (генерируется)
├── results/                   # metrics.txt + latencies.csv (генерируется)
└── checkpoints/               # чекпоинты Flink (генерируется)
```
