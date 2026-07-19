"""
The real-Kafka counterpart to stream_consumer.py: consumes from an
actual Kafka broker via kafka-python and runs the identical
telemetry -> RDF -> real-time SHACL pipeline as the in-process demo.

Requires:
    pip install -r requirements-real-kafka.txt
    docker compose -f docker/docker-compose.yml up -d
    python src/real_kafka_producer.py   # in another terminal, or first

Run:
    python src/real_kafka_consumer.py
"""
import json

from kafka import KafkaConsumer
from rdflib import Graph

from _common import banner, SHAPES_PATH, DATA_DIR
from stream_producer import TOPIC
from stream_consumer import process_stream


class _KafkaConsumerAdapter:
    """Adapts kafka-python's KafkaConsumer to the same iterable-of-
    messages-with-.value surface kafka_sim.SimpleConsumer exposes, so
    process_stream() from stream_consumer.py works unmodified against
    either backend."""

    def __init__(self, topic: str, bootstrap_servers: str = "localhost:9092") -> None:
        self._consumer = KafkaConsumer(
            topic,
            bootstrap_servers=bootstrap_servers,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            consumer_timeout_ms=5000,  # stop after 5s of no new messages, for the demo
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
        )

    def __iter__(self):
        for record in self._consumer:
            yield _Msg(record.value)


class _Msg:
    def __init__(self, value):
        self.value = value


def main() -> None:
    banner("Consuming telemetry from a real Kafka broker")
    g = Graph().parse(DATA_DIR / "digital_twin_static.ttl", format="turtle")
    shapes_graph = Graph().parse(SHAPES_PATH, format="turtle")

    consumer = _KafkaConsumerAdapter(TOPIC)
    alerts = process_stream(g, shapes_graph, consumer)

    out_path = DATA_DIR / "digital_twin_streamed_real_kafka.ttl"
    g.serialize(destination=str(out_path), format="turtle")
    print(f"\nSaved to {out_path}. {len(alerts)} alert(s) raised.")


if __name__ == "__main__":
    main()
