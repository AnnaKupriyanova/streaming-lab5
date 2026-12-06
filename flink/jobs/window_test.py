"""Мини-тест: окна + watermark + allowedLateness + side output в PyFlink."""
import json
import time

from pyflink.common import Types, Duration
from pyflink.common.time import Time
from pyflink.common.watermark_strategy import WatermarkStrategy, TimestampAssigner
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.window import TumblingEventTimeWindows
from pyflink.datastream.output_tag import OutputTag


class Ts(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp: int) -> int:
        return int(json.loads(value)["event_time"])


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    env.get_config().set_auto_watermark_interval(100)

    now = int(time.time() * 1000)
    # 20 нормальных событий за ~2 минуты event-time + 1 сильно опоздавшее
    events = []
    base = now - now % 60000 - 120000  # начало окна 2 минуты назад
    for i in range(20):
        events.append(json.dumps({"user_id": "u1", "amount": 10.0 + i,
                                  "event_time": base + i * 6000}))
    # опоздавшее на 10 минут относительно текущего watermark
    events.append(json.dumps({"user_id": "u1", "amount": 999.0,
                              "event_time": base - 600000}))
    # событие-"драйвер" watermark далеко вперёд, чтобы окна закрылись
    events.append(json.dumps({"user_id": "u1", "amount": 1.0,
                              "event_time": base + 360000}))

    ds = env.from_collection(events, type_info=Types.STRING())
    ds = ds.assign_timestamps_and_watermarks(
        WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(5))
        .with_timestamp_assigner(Ts())
    )

    late_tag = OutputTag("late-data", Types.TUPLE([Types.STRING(), Types.DOUBLE(), Types.LONG()]))
    amounts = ds.map(
        lambda v: (json.loads(v)["user_id"], float(json.loads(v)["amount"]), 1),
        output_type=Types.TUPLE([Types.STRING(), Types.DOUBLE(), Types.LONG()]),
    )
    windowed = (
        amounts.key_by(lambda t: t[0], key_type=Types.STRING())
        .window(TumblingEventTimeWindows.of(Time.minutes(1)))
        .allowed_lateness(60 * 1000)
        .side_output_late_data(late_tag)
        .reduce(lambda a, b: (a[0], a[1] + b[1], a[2] + b[2]))
    )
    windowed.map(lambda t: f"WINDOW {t}", output_type=Types.STRING()).print()
    windowed.get_side_output(late_tag).map(lambda t: f"LATE {t}",
                                           output_type=Types.STRING()).print()

    env.execute("window-test")


if __name__ == "__main__":
    main()
