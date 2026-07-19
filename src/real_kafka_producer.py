"""
The real-Kafka counterpart to stream_producer.py: identical event
generation logic, published to an actual Kafka broker via kafka-python
instead of the in-process simulator.

Requires:
    pip install -r requirements-real-kafka.txt
    docker compose -f docker/docker-compose.yml up -d

Run:
    python src/real_kafka_producer.py
"""
from kafka import KafkaProducer
import json

from _common import banner
from stream_producer import TOPIC, produce_events


class _KafkaProducerAdapter:
    """Adapts kafka-python's KafkaProducer to the same .send/.flush
    surface kafka_sim.SimpleProducer exposes, so produce_events() from
    stream_producer.py works unmodified against either backend."""

    def __init__(self, bootstrap_servers: str = "localhost:9092") -> None:
        self._producer = KafkaProducer(
            bootstrap_servers=bootstrap_servers,
            value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        )

    def send(self, topic: str, value: dict) -> None:
        self._producer.send(topic, value)

    def flush(self) -> None:
        self._producer.flush()


def main() -> None:
    banner("Producing telemetry to a real Kafka broker")
    producer = _KafkaProducerAdapter()
    n = produce_events(producer)
    print(f"Published {n} events to topic '{TOPIC}' on localhost:9092.")


if __name__ == "__main__":
    main()
