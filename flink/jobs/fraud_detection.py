"""Fraud Detection — потоковый пайплайн на PyFlink (true streaming).

Kafka(transactions) -> parse+watermark -> keyBy(user_id)
    |- KeyedProcessFunction: state (ValueState+TTL) + Redis Feature Store
    |      + ONNX-инференс -> predictions / fraud-alerts / dlq-transactions
    |- TumblingEventTimeWindow(1 min) + allowedLateness(1 min)
           -> window-totals; опоздавшие сверх латентности -> late-data

Exactly-once: checkpointing 1 c в режиме EXACTLY_ONCE + восстановление state
из чекпоинта; идемпотентность на стороне потребителя — дедупликация по tx_id.
"""

import json
import os
import sys
import time

# features.py лежит рядом с джобой в /opt/flink/jobs
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from features import build_features  # noqa: E402

from pyflink.common import Types, Duration  # noqa: E402
from pyflink.common.time import Time  # noqa: E402
from pyflink.common.serialization import SimpleStringSchema  # noqa: E402
from pyflink.common.watermark_strategy import (  # noqa: E402
    WatermarkStrategy, TimestampAssigner,
)
from pyflink.datastream import StreamExecutionEnvironment, CheckpointingMode  # noqa: E402
from pyflink.datastream.functions import (  # noqa: E402
    KeyedProcessFunction, ProcessFunction, RuntimeContext,
)
from pyflink.datastream.state import ValueStateDescriptor, StateTtlConfig  # noqa: E402
from pyflink.datastream.window import TumblingEventTimeWindows  # noqa: E402
from pyflink.datastream.output_tag import OutputTag  # noqa: E402
from pyflink.datastream.connectors.kafka import (  # noqa: E402
    KafkaSource, KafkaOffsetsInitializer, KafkaSink,
    KafkaRecordSerializationSchema, DeliveryGuarantee,
)

KAFKA = os.environ.get("KAFKA", "kafka:9092")
REDIS_HOST = os.environ.get("REDIS_HOST", "redis")
REDIS_PORT = int(os.environ.get("REDIS_PORT", "6379"))
MODEL_PATH = os.environ.get("MODEL_PATH", "/opt/flink/models/fraud.onnx")
MODEL_VERSION = "fraud.onnx:v1"
ALERT_SCORE_THRESHOLD = 0.5
ALERT_SPIKE_FACTOR = 10.0


# ---------------------------------------------------------------- watermarks
class JsonTimestampAssigner(TimestampAssigner):
    """Event time из поля event_time (мс с эпохи) внутри JSON-события."""

    def extract_timestamp(self, value, record_timestamp: int) -> int:
        try:
            return int(json.loads(value)["event_time"])
        except Exception:
            return record_timestamp


# ------------------------------------------------------------ fraud inference
class FraudInference(KeyedProcessFunction):
    """Stateful-детекция + online-инференс ONNX-модели.

    State: ValueState(last_amount) с TTL 24 ч — правило «сумма выросла
    в 10 раз относительно прошлой транзакции пользователя».
    """

    def open(self, runtime_context: RuntimeContext):
        descriptor = ValueStateDescriptor("last_amount", Types.DOUBLE())
        ttl = (
            StateTtlConfig.new_builder(Time.hours(24))
            .set_update_type(StateTtlConfig.UpdateType.OnCreateAndWrite)
            .cleanup_full_snapshot()
            .build()
        )
        descriptor.enable_time_to_live(ttl)
        self.last_amount_state = runtime_context.get_state(descriptor)

        # ждём, пока model-trainer положит ONNX-модель на общий том
        import onnxruntime as ort
        import redis

        for _ in range(300):
            if os.path.exists(MODEL_PATH):
                break
            time.sleep(2)
        self.session = ort.InferenceSession(MODEL_PATH, providers=["CPUExecutionProvider"])
        self.input_name = self.session.get_inputs()[0].name
        self.redis = redis.Redis(host=REDIS_HOST, port=REDIS_PORT, socket_timeout=1)

        mg = runtime_context.get_metrics_group()
        self.cnt_in = mg.counter("events_in")
        self.cnt_alert = mg.counter("alerts")
        self.cnt_error = mg.counter("errors")

    def process_element(self, value, ctx: "KeyedProcessFunction.Context"):
        self.cnt_in.inc()
        try:
            tx = json.loads(value)
            history = self._history_amounts(tx["user_id"])
            feats = build_features(tx["amount"], history)
            score = self._infer(feats)

            last_amount = self.last_amount_state.value()
            spike = last_amount is not None and tx["amount"] > last_amount * ALERT_SPIKE_FACTOR
            self.last_amount_state.update(float(tx["amount"]))

            alert = bool(score >= ALERT_SCORE_THRESHOLD or spike)
            if alert:
                self.cnt_alert.inc()

            yield json.dumps({
                "tx_id": tx["tx_id"],
                "user_id": tx["user_id"],
                "amount": tx["amount"],
                "score": round(float(score), 6),
                "alert": alert,
                "rule_spike": bool(spike),
                "features": feats,
                "event_time": tx["event_time"],
                "proc_time": int(time.time() * 1000),
                "model_version": MODEL_VERSION,
            })
        except Exception as exc:  # ошибки данных -> DLQ
            self.cnt_error.inc()
            yield json.dumps({
                "error": True,
                "reason": str(exc)[:300],
                "raw": value[:1000],
                "ts": int(time.time() * 1000),
            })

    def _history_amounts(self, user_id):
        """Feature Store (Redis): последние 10 сумм транзакций пользователя."""
        try:
            raw = self.redis.lrange(f"tx:{user_id}", 0, 9)
            return [json.loads(r)["amount"] for r in raw]
        except Exception:
            return []

    def _infer(self, feats):
        import numpy as np
        x = np.array([feats], dtype=np.float32)
        proba = self.session.run(None, {self.input_name: x})[1]
        return float(proba[0][1])


# -------------------------------------------------------------------- helpers
def kafka_sink(topic: str) -> KafkaSink:
    return (
        KafkaSink.builder()
        .set_bootstrap_servers(KAFKA)
        .set_record_serializer(
            KafkaRecordSerializationSchema.builder()
            .set_topic(topic)
            .set_value_serialization_schema(SimpleStringSchema())
            .build()
        )
        .set_delivery_guarantee(DeliveryGuarantee.AT_LEAST_ONCE)
        .build()
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()

    # ---- checkpointing: exactly-once semantics
    env.enable_checkpointing(2000, CheckpointingMode.EXACTLY_ONCE)  # каждые 2 секунды
    cc = env.get_checkpoint_config()
    cc.set_min_pause_between_checkpoints(500)
    cc.set_checkpoint_timeout(60000)
    cc.set_max_concurrent_checkpoints(1)
    cc.set_tolerable_checkpoint_failure_number(3)
    env.get_config().set_auto_watermark_interval(200)

    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(KAFKA)
        .set_topics("transactions")
        .set_group_id("fraud-detector")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .set_property("fetch.max.wait.ms", "50")  # не ждать накопления fetch-пачки
        .set_property("fetch.min.bytes", "1")
        .build()
    )

    stream = env.from_source(source, WatermarkStrategy.no_watermarks(), "kafka-transactions")

    # ---- ветка 1 (latency-critical): без watermark-оператора —
    # меньше python-стадий на горячем пути (окнам event time не нужен здесь)
    predictions = (
        stream.key_by(lambda v: json.loads(v)["user_id"], key_type=Types.STRING())
        .process(FraudInference(), output_type=Types.STRING())
        .name("fraud-inference")
    )
    predictions.filter(lambda v: not json.loads(v).get("error")).sink_to(kafka_sink("predictions"))
    predictions.filter(lambda v: json.loads(v).get("error")).sink_to(kafka_sink("dlq-transactions"))
    (
        predictions
        .filter(lambda v: (not json.loads(v).get("error")) and json.loads(v)["alert"])
        .sink_to(kafka_sink("fraud-alerts"))
    )

    # ---- ветка 2: окна 1 мин + allowedLateness + side output для late-данных
    # bounded out-of-orderness 5 c: watermark = max(event_time) - 5 с;
    # with_idleness — иначе «пустой» параллельный инстанс источника
    # (партиций меньше, чем parallelism) держит watermark на LONG_MIN
    # и окна не срабатывают никогда.
    timed_stream = stream.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5))
        .with_idleness(Duration.of_seconds(5))
        .with_timestamp_assigner(JsonTimestampAssigner())
    )

    late_tag = OutputTag("late-data", Types.TUPLE([Types.STRING(), Types.DOUBLE(), Types.LONG()]))

    def to_amount_tuple(v):
        d = json.loads(v)
        return d["user_id"], float(d["amount"]), 1

    amounts = timed_stream.map(
        to_amount_tuple,
        output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE(), Types.LONG()]),
    )
    windowed = (
        amounts.key_by(lambda t: t[0], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(60 * 1000)  # 1 минута, мс
        .side_output_late_data(late_tag)
        .reduce(lambda a, b: (a[0], a[1] + b[1], a[2] + b[2]))
    )
    windowed.map(
        lambda t: json.dumps({"user_id": t[0], "window_total": t[1], "window_count": t[2]}),
        output_type=Types.STRING(),
    ).sink_to(kafka_sink("window-totals"))
    windowed.get_side_output(late_tag).map(
        lambda t: json.dumps({"user_id": t[0], "amount": t[1], "late": True}),
        output_type=Types.STRING(),
    ).sink_to(kafka_sink("late-data"))

    env.execute("fraud-detection-streaming")


if __name__ == "__main__":
    main()
