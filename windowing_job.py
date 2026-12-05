import json
import math
import os
import re
from datetime import datetime, timezone

from pyflink.common import Duration, SimpleStringSchema, Time, Types
from pyflink.common.watermark_strategy import TimestampAssigner, WatermarkStrategy
from pyflink.datastream import StreamExecutionEnvironment
from pyflink.datastream.connectors.kafka import (
    KafkaOffsetsInitializer,
    KafkaRecordSerializationSchema,
    KafkaSink,
    KafkaSource,
)
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.datastream.window import (
    EventTimeSessionWindows,
    SlidingEventTimeWindows,
    TumblingEventTimeWindows,
)


def parse_event(message):
    kind, key, timestamp, value = message.split(",")
    number = float(value)
    if not re.fullmatch(r"[a-zA-Z0-9_-]+", key) or not math.isfinite(number):
        raise ValueError(f"Chave ou valor inválido: {message}")
    return kind, key, int(timestamp), number


class EventTimestamp(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        return value[2]


class WindowStats(AggregateFunction):
    def create_accumulator(self):
        return 0.0, 0

    def add(self, value, accumulator):
        total, count = accumulator
        return total + value[3], count + 1

    def get_result(self, accumulator):
        return accumulator

    def merge(self, first, second):
        return first[0] + second[0], first[1] + second[1]


def utc_timestamp(timestamp_ms):
    return datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc).isoformat().replace(
        "+00:00", "Z"
    )


class WindowResult(ProcessWindowFunction):
    def __init__(self, name):
        self.name = name

    def process(self, key, context, elements):
        total, count = next(iter(elements))
        window = context.window()
        result = {
            "window": self.name,
            "key": key,
            "start": utc_timestamp(window.start),
            "end": utc_timestamp(window.end),
            "count": count,
        }
        if self.name != "session":
            result["average"] = round(total / count, 2)
        yield json.dumps(result, allow_nan=False)


def summarize(events, kind, tolerance_seconds, window, name):
    watermarks = WatermarkStrategy.for_bounded_out_of_orderness(
        Duration.of_seconds(tolerance_seconds)
    ).with_timestamp_assigner(EventTimestamp())

    return (
        events.filter(lambda event: event[0] == kind)
        .assign_timestamps_and_watermarks(watermarks)
        # O marcador avança o relógio do fluxo e fica fora das agregações.
        .filter(lambda event: event[1] != "_watermark")
        .key_by(lambda event: event[1], key_type=Types.STRING())
        .window(window)
        .aggregate(
            WindowStats(),
            WindowResult(name),
            accumulator_type=Types.TUPLE([Types.DOUBLE(), Types.LONG()]),
            output_type=Types.STRING(),
        )
    )


def main():
    brokers = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092")
    env = StreamExecutionEnvironment.get_execution_environment()
    env.set_parallelism(1)
    source = (
        KafkaSource.builder()
        .set_bootstrap_servers(brokers)
        .set_topics("window-events")
        .set_group_id("pyflink-windowing")
        .set_starting_offsets(KafkaOffsetsInitializer.earliest())
        .set_value_only_deserializer(SimpleStringSchema())
        .build()
    )
    events = env.from_source(
        source, WatermarkStrategy.no_watermarks(), "Kafka window-events"
    ).map(parse_event)

    tumbling = summarize(
        events, "sensor", 10, TumblingEventTimeWindows.of(Time.minutes(5)), "tumbling"
    )
    sliding = summarize(
        events, "transaction", 30,
        SlidingEventTimeWindows.of(Time.minutes(10), Time.minutes(1)), "sliding",
    )
    session = summarize(
        events, "activity", 10, EventTimeSessionWindows.with_gap(Time.minutes(15)), "session"
    )

    serializer = (
        KafkaRecordSerializationSchema.builder()
        .set_topic("window-results")
        .set_value_serialization_schema(SimpleStringSchema())
        .build()
    )
    sink = KafkaSink.builder().set_bootstrap_servers(brokers).set_record_serializer(serializer).build()
    tumbling.union(sliding, session).sink_to(sink).name("Kafka window-results")
    env.execute("PyFlink | Tumbling, Sliding e Session")


if __name__ == "__main__":
    main()
