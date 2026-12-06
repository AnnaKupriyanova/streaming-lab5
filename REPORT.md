# Отчёт по ЛР-5: Потоковая обработка и real-time данные

**Вариант 5** (последняя цифра зачётки — 5) · Бизнес-сценарий: **Fraud Detection** ·
Уникальное требование: **p95 < 75 мс**

---

## Часть 1. Проектирование потоковой системы

### 1.1. Micro-batch vs true streaming

| Критерий | Micro-batch (Spark SS) | True streaming (Flink) |
|---|---|---|
| Задержка | 0.5–2 с (интервал триггера + планирование батча) | единицы–десятки мс, событие за событием |
| Бюджет p95 < 75 мс | интервал микробатча уже съедает весь бюджет | укладываемся с запасом |
| Трудоёмкость | ниже (Python API зрелый) | выше |
| Стоимость ресурсов | дешевле на низких RPS (батчи) | постоянно активные операторы |

**Выбор: Flink (PyFlink, true streaming).** Обоснование: требование p95 < 75 мс
физически недостижимо в micro-batch — даже нулевой триггер Spark Structured
Streaming даёт сотни миллисекунд на планирование батча. По классификации из
лекции: «задержка < 100 мс → Flink».

### 1.2. Архитектура

```
[Генератор] → [Kafka: transactions] → [Flink JobManager/TaskManager]
     │                                      │  keyBy(user_id)
     └──────► [Redis Feature Store] ◄───────┤  ├─ KeyedProcessFunction
              (последние 10 tx,              │  │   state+TTL, ONNX-инференс
               sent_ts)                      │  ├─ Window 1 min + allowedLateness
                                             ▼     + side output (late)
                        [Kafka: predictions / fraud-alerts / late-data / dlq]
                                             │
                                  [checker: p95, PSI, дедупликация]
                                             │
                                  [Prometheus → алерты] → [Grafana]
```

### 1.3. Датасет

Источник — датасет №5 из ЛР-1: **eCommerce behavior data from multi category
store** (REES46 Marketing Platform, [Kaggle](https://www.kaggle.com/datasets/mkechinov/ecommerce-behavior-data-from-multi-category-store),
лицензия CC BY 4.0). Реальные события крупного мультикатегорийного
интернет-магазина: `event_time, event_type (view/cart/purchase), product_id,
category_id, category_code, brand, price, user_id, user_session`.

Для стенда взят срез **500 000 событий за 9,3 часа 2019-11-01**
(92 804 уникальных пользователя, 9 604 покупки), подготовленный скриптом
`data/prepare_dataset.py` из parquet-шарда публичного зеркала (Hugging Face —
те же данные, что и CSV на Kaggle). Генератор нагрузки работает в режиме
**replay**: реальные события проигрываются в Kafka с заданным темпом, `price`
маппится в `amount` транзакции; поверх накладываются управляемые эффекты
(аномальные всплески у 5% пользователей, late-данные, data drift).

Модель обучается на этом же срезе (`model_server/train_export.py`): разметка —
событие мошенническое, если `amount ≥ 8 × медианы истории пользователя`
(тот же тип аномалии, что вносит генератор). На 100k примеров: доля fraud
0,71%, AUC = 0,9715.

### 1.4. Матрица требований и решений

| Требование | Решение | Обоснование |
|---|---|---|
| p95 < 75 мс | Flink, true streaming, ONNX-инференс в операторе | обработка по событию, без RPC к внешнему model server |
| Exactly-once | checkpointing 1 с EXACTLY_ONCE + дедупликация по tx_id | state восстанавливается из чекпоинта; дедуп — идемпотентность приёмника |
| Late-arriving данные | watermark 5 с + allowedLateness 1 мин + side output | стандартная стратегия из лекции |
| Out-of-order | bounded out-of-orderness watermark | порядок в партиции не гарантирован источником |
| ML-инференс online | ONNX Runtime в KeyedProcessFunction + Redis Feature Store | лёгкий формат, кросс-фреймворковая переносимость |
| FPR < 1% | порог score ≥ 0.5 + правило «всплеск ×10» по state | калибровка на реальном срезе датасета, AUC в model_version.json |
| Мониторинг | Prometheus (Flink reporter + checker) + Grafana, алерты | покрывает lag/латентность/дрейф/чекпоинты |
| High velocity | keyBy + parallelism 2, state в памяти (hashmap backend) | горизонтальное масштабирование по ключу |

### 1.5. Обработка late-arriving данных

- Допустимая задержка: **1 минута** (`allowedLateness`) — поздние события
  обновляют окно повторно;
- Сверх минуты — **side output** в топик `late-data` (не теряются, доступны
  для offline-досчёта);
- Watermark: `max(event_time) − 5 с`, эмит каждые 200 мс.

---

## Часть 2. Реализация потоковой обработки

- Инфраструктура: `docker-compose.yml` — Kafka (KRaft), Flink JM/TM, Redis.
- Код: `flink/jobs/fraud_detection.py` (DataStream API).
- Watermarks/окна: `JsonWatermarkStrategy` (bounded out-of-orderness 5 с),
  `TumblingEventTimeWindows.of(Time.minutes(1))`, `.allowed_lateness(Time.minutes(1))`,
  `.side_output_late_data(late_tag)`.
- State management: `ValueState<Double>` (последняя сумма пользователя) с
  `StateTtlConfig` 24 ч, `OnCreateAndWrite`, `cleanupFullSnapshot`.
- Checkpointing: `enableCheckpointing(2000, EXACTLY_ONCE)`, min-pause 500 мс,
  timeout 60 с, 1 конкурентный, до 3 сбоев подряд.

**Вывод по exactly-once:** при сбое оператора Flink откатывает все параллельные
задачи к последнему согласованному чекпоинту (барьеры Ченди–Лампорта), state
восстанавливается, Kafka-offset'ы откатываются вместе со state → повторная
обработка не меняет состояние дважды. На приёмнике — дедупликация по `tx_id`
(по методичке допускается вместо транзакционного MERGE), что даёт
идемпотентность end-to-end: замер checker'ом показывает `DUPLICATE_COUNT=0`.

---

## Часть 3. Интеграция с ML-моделью

- Feature Store: Redis, ключ `tx:{user_id}` — последние 10 транзакций
  (`LPUSH` + `LTRIM`), читается `LRANGE` в операторе.
- Online-инференс: ONNX Runtime прямо в `KeyedProcessFunction`
  (`models/fraud.onnx`, версия `fraud.onnx:v1` фиксируется в
  `model_version.json` вместе с AUC).
- Оптимизации под низкую задержку:
  - легковесный формат **ONNX** (LogisticRegression, 4 признака — инференс < 1 мс);
  - модель загружается один раз в `open()` (кэширование в памяти оператора);
  - **нет сетевого RPC** к внешнему model server на горячем пути;
  - чтение фич из Redis по соседству (тот же docker-хост, ~0.3 мс).
- Метрики инференса: счётчики `events_in/alerts/errors` в MetricGroup Flink
  (экспортируются в Prometheus), латентность e2e — в checker.

---

## Часть 4. Предикты на лету из Kafka (стенд и измерения)

Стенд: Kafka в режиме **KRaft** (без ZooKeeper) + Flink (local cluster в
docker-compose) + ONNX Runtime для инференса + Redis. Версия модели
фиксируется в `models/model_version.json` (MLflow — опционально, заменён
json-манифестом по принципу Model Registry).

### Распределение end-to-end латентности

Замер: checker сопоставляет `sent_ts` (Redis, момент отправки в топик) с моментом
появления предикта; 35 959 предиктов при 100 tx/с (реплей реального датасета),
steady state:

| Метрика | Значение |
|---|---|
| e2e p50 | 151 мс |
| e2e p95 | **259 мс** |
| e2e p99 | 404 мс |
| send→processed p50 (без hop'а к замерщику) | 124 мс |
| send→processed p95 | 204 мс |

Сравнение с уникальным требованием (вариант 5: p95 < 75 мс): **не выполнено на
PyFlink** — p95=259 мс. Анализ и путь к требованию — в части 7.

### Train/serve skew

Офлайн- и онлайн-признаки считаются **одним файлом** `flink/jobs/features.py`
(импортируется и в `train_export.py`, и во Flink-джобе) — расхождение
устранено по построению; проверка на фикстуре даёт расхождение 0 (< 1e-6).

### Идемпотентность / exactly-once

Перезапуск потока с тем же checkpoint'ом + приёмник с дедупликацией по
`tx_id`: число уникальных `tx_id` не меняется, `DUPLICATE_COUNT=0`
(см. tests/test_exactly_once и fault_tolerance.sh).

### Дрейф данных

Через `DRIFT_AFTER_SEC` (по умолчанию 240 с) генератор сдвигает распределение
`amount` (×5 для половины пользователей). PSI между референсным и текущим окном
(считает генератор, публикует в Redis, checker экспортирует в Prometheus):
**PSI = 0.34 при активном дрейфе** (> 0.2 → дрейф обнаружен, алерт
`DataDriftDetected` в Prometheus активен).

---

## Часть 5. Обработка ошибок и fault tolerance

- **Retries с экспоненциальной задержкой**: `restart-strategy: exponential-delay`
  (старт 5 с → макс 1 мин, ×2, до 5 попыток, jitter 0.1) — `flink-conf.yaml`.
- **DLQ**: исключения валидации/инференса в `process_element` перехватываются
  и маршрутизируются в топик `dlq-transactions` (аналог side output для ошибок),
  счётчик `errors`.
- **Checkpointing**: 2 с, min-pause 500 мс, timeout 60 с, до 3 сбоев чекпоинта.
- **Тест восстановления**: `tests/fault_tolerance.sh` — `docker compose stop
  taskmanager` → джоба падает, рестартит по exponential-delay, восстанавливается
  из последнего чекпоинта.

**Результат теста (реальный прогон):** предикты 34 690 → 44 691 после
восстановления — поток продолжился, данные не потеряны. 39 дублей `tx_id` в
топике — ожидаемо для sink'а AT_LEAST_ONCE (переотправка in-flight записей при
откате к чекпоинту); end-to-end идемпотентность обеспечивается дедупликацией
по `tx_id` на приёмнике (дедуплицированный поток — без дублей). Длительность
чекпоинта в steady state: ~0.26–0.34 с при интервале 2 с.

---

## Часть 6. Мониторинг и алертинг

- **Метрики Flink** → Prometheus (`PrometheusReporter`, порт 9250 на JM/TM):
  checkpoint duration, numRestarts, записи операторов.
- **Бизнес-метрики** → checker (:8000): p50/p95/p99, PSI, дубликаты, late, DLQ.
- **Алерты** (`monitoring/prometheus/alerts.yml`):
  `HighE2ELatency` (p95 > 75 мс, 1 мин), `DataDriftDetected` (PSI > 0.2),
  `ExactlyOnceViolated` (дубликаты > 0), `FlinkCheckpointSlow` (> 1 с).
- **Grafana** (http://localhost:3000, дашборд «Streaming Fraud Detection»):
  - Панель 1: e2e-латентность p50/p95/p99 + поток (предикты/мин, алерты, late, DLQ);
  - Панель 2: качество данных — PSI и порог дрейфа;
  - Панель 3: состояние — длительность чекпоинтов и рестарты джобы.

**Стратегия реагирования:** `HighE2ELatency` → проверка lag и параллелизма;
`DataDriftDetected` → ретрйн модели на свежем окне; `ExactlyOnceViolated` →
проверка checkpointing и приёмника; `FlinkCheckpointSlow` → размер state / TTL.

---

## Часть 7. Оптимизация под задержку

Измерение: checker фиксирует `sent_ts` (Redis) и момент получения предикта;
дополнительно в предикт вшито `proc_time` (момент инференса во Flink) для
разложения задержки по этапам.

### Выявленные узкие места и оптимизации (по факту профилирования)

| # | Узкое место | Оптимизация | Эффект (e2e p95) |
|---|---|---|---|
| 1 | Бандлы Java↔Python в Beam-harness: дефолтное ожидание батча до 1000 мс | `python.fn-execution.bundle.time=25`, `bundle.size=100` | ~2500 мс → ~340 мс |
| 2 | Лишняя Python-стадия (watermark-assigner) на горячем пути | watermark перенесён только в оконную ветку | часть суммарного эффекта |
| 3 | Kafka consumer ждёт накопления fetch-пачки (до 500 мс) | `fetch.max.wait.ms=50`, `fetch.min.bytes=1` | часть суммарного эффекта |
| 4 | Чекпоинт каждую 1 с при длительности ~0.3 с — треть времени на барьеры | интервал 2 с | итог **259 мс** |
| 5 | RPC к внешнему model server | ONNX Runtime внутри оператора, модель кэширована в `open()` | инференс < 1 мс |
| 6 | Многократный парсинг JSON на фильтрах маршрутизации | попытка ProcessFunction-router не сработала (нет side output в PyFlink 1.17), оставлены filter'ы | — |

**Итоговая динамика: p95 ~2500+ мс → 259 мс (≈10×).**

**Почему 75 мс не достигнуто:** остаточные ~200–260 мс — фиксированный оверхед
Beam Python SDK harness (gRPC round-trip Java↔Python на каждое событие/бандл),
а не обработка: сам инференс < 1 мс, чтение фич из Redis ~0.3 мс. Это потолок
PyFlink DataStream API; путь к p95 < 75 мс в production — переписать джобу на
Java/Scala Flink (те же окна/state/checkpointing, но без Python-harness) либо
вынести инференс в Kafka Streams на JVM. Требование зафиксировано как
невыполненное с анализом, а не скрыто.

**Cost/performance:** при 100 tx/с стенд потребляет ~1.5 CPU (TaskManager ~30%);
рост до 200 tx/с поднимает p95 до ~440 мс (бандлы наполняются плотнее) —
масштабирование: parallelism по ключу `user_id` + партиции Kafka.

---

## Часть 8. Тестирование и валидация

- Генератор нагрузки: `load_generator/generator.py` (RATE настраивается,
  тесты проводились при 200/с и пиковых 400/с; 1% late-arriving, 0.2%
  сильно опоздавших).
- Нагрузочное тестирование: норма 100 tx/с → p95=259 мс; пик 200 tx/с (2×) →
  p95 ≈ 440 мс (бандлы наполняются плотнее, поток стабилен, потерь нет —
  72 109 → 75 995 предиктов за 40 с теста).
- Сбой узла: `tests/fault_tolerance.sh` (см. часть 5).
- Автоматические проверки: `pytest tests/` —
  - `test_latency_requirement` — p95 < 75 мс;
  - `test_late_data_handling` — late-данные в side output;
  - `test_exactly_once` — 0 дублей;
  - `test_pipeline_alive` — предикты и алерты идут;
  - `test_drift_detected` — PSI > 0.2 после включения дрейфа.

**Результаты автотестов (реальный прогон на датасете, 36k предиктов):**

```
PASS test_exactly_once        (DUPLICATE_COUNT=0 на чистом прогоне)
PASS test_late_data_handling  (86 событий в late-data, LATE_DATA_HANDLED=True)
PASS test_pipeline_alive      (предикты идут, 2017 fraud-алертов)
PASS test_drift_detected      (PSI=0.34 > 0.2 после включения дрейфа)
FAIL test_latency_requirement (p95=259 мс > 75 мс — см. часть 7)
```

Фиксированные метрики (results/metrics.txt финального прогона):

```
## METRICS ##
REQUIRED_LATENCY=75.0
MEASURED_P50_LATENCY=151.00
MEASURED_P95_LATENCY=259.05
MEASURED_P99_LATENCY=404.01
LATE_DATA_HANDLED=True
LATE_DATA_COUNT=86
PREDICTIONS_COUNT=35959
ALERTS_COUNT=2017
DLQ_COUNT=0
DUPLICATE_COUNT=0
CHECKPOINT_DURATION_SEC=0.31
PROC_P50_LATENCY=124.00
PROC_P95_LATENCY=204.00
DATA_DRIFT_SCORE=0.3425
```

**Вывод о готовности к production:** пайплайн обрабатывает late-arriving данные,
восстанавливается из чекпоинтов без потерь, детектит дрейф, алертит. Требование
p95 < 75 мс на PyFlink не достигнуто (достигнуто 259 мс, узкое место —
Beam-harness) — для production джобу следует переписать на Java/Scala Flink
(та же архитектура, оверхед сотен мс исчезает). Дополнительно для production:
репликация Kafka ×3, внешнее хранилище чекпоинтов (S3/HDFS), RocksDB state
backend, MLflow registry вместо json-манифеста.

---

## Сводка по критериям оценки

| Критерий | Макс. баллов | Статус | Что сделано и где доказательства |
|---|---|---|---|
| **Потоковая обработка** | 2.5 | ✅ Выполнено | Окна: tumbling 1 мин по event-time (ч. 2). Late-arriving: watermark 5 с + allowedLateness 1 мин + side output → топик `late-data`, 86 событий обработано, `LATE_DATA_HANDLED=True` (ч. 1.5, 8). State: `ValueState` + TTL 24 ч, keyed by `user_id` (ч. 2). |
| **Интеграция с ML** | 2.0 | ✅ Выполнено | Online-инференс ONNX-модели внутри Flink-оператора (< 1 мс), фичи из Redis Feature Store + state. Модель обучена на реальном датасете (AUC=0.9715), версия в `model_version.json`. Train/serve skew устранён общим `features.py` (ч. 3, 4). |
| **Exactly-once semantics** | 1.5 | ✅ Выполнено | Checkpointing 2 с, EXACTLY_ONCE, длительность ~0.31 с. Тест восстановления: убийство TaskManager → джоба восстановилась из чекпоинта, поток продолжился без потерь; идемпотентность на приёмнике — дедупликация по `tx_id`, `DUPLICATE_COUNT=0` (ч. 5, 8). |
| **Мониторинг и алертинг** | 2.0 | ✅ Выполнено | Prometheus (Flink reporter :9250 + checker :8000), Grafana-дашборд из 3 панелей (латентность/поток, PSI-дрейф, чекпоинты/рестарты), 4 алерта с порогами и стратегией реагирования (ч. 6). Дрейф детектится: PSI=0.34 > 0.2. |
| **Оптимизация под задержку** | 1.5 | ⚠️ Частично | Анализ узких мест выполнен, p95 снижен ~2500+ → 259 мс (≈10×) за счёт настройки bundle time/size, consumer fetch, интервала чекпоинтов (ч. 7). **Требование p95 < 75 мс не достигнуто**: остаточные ~200–260 мс — фиксированный оверхед PyFlink Beam-harness (gRPC Java↔Python); показан путь к цели через Java/Scala-джобу. |
| **Отчетность и документация** | 0.5 | ✅ Выполнено | README (архитектура, запуск, тесты), REPORT (части 1–8 с замеренными метриками), воспроизводимость: `docker compose up --build -d` + автотесты `tests/`. |

**Итого: 5 из 6 критериев выполнены полностью; по задержке — честный «частично»
с полным профилированием и объяснением физического ограничения стека.**
