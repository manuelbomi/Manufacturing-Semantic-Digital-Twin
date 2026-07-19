"""
An in-process stand-in for a Kafka broker, so the streaming pipeline
runs anywhere with plain Python -- no Docker or JVM required to see the
architecture work end to end.

The producer/consumer surface intentionally mirrors kafka-python's real
API (`producer.send(topic, value)`, iterating a consumer yields
messages with a `.value`) so swapping this module for the real thing is
a one-line change. See docker/ for a docker-compose.yml that runs an
actual Kafka broker plus real_kafka_producer.py / real_kafka_consumer.py
built on kafka-python against it, for anyone who wants the full-fidelity
version.

Run directly for a smoke test:
    python src/kafka_sim.py
"""
import json
import queue
from dataclasses import dataclass
from typing import Any, Iterator


class InProcessBroker:
    """A dict of topic name -> an unbounded, in-memory FIFO queue."""

    def __init__(self) -> None:
        self._topics: dict[str, "queue.Queue[bytes]"] = {}

    def topic(self, name: str) -> "queue.Queue[bytes]":
        return self._topics.setdefault(name, queue.Queue())


@dataclass
class Message:
    topic: str
    value: Any  # already JSON-decoded, matching kafka-python's value_deserializer behavior


class SimpleProducer:
    """Mirrors kafka_python.KafkaProducer.send(topic, value)."""

    def __init__(self, broker: InProcessBroker) -> None:
        self._broker = broker

    def send(self, topic: str, value: dict) -> None:
        self._broker.topic(topic).put(json.dumps(value).encode("utf-8"))

    def flush(self) -> None:
        pass  # nothing buffered in this simulator


class SimpleConsumer:
    """Mirrors iterating a kafka_python.KafkaConsumer: `for msg in consumer`."""

    def __init__(self, broker: InProcessBroker, topic: str, *, max_messages: int | None = None) -> None:
        self._queue = broker.topic(topic)
        self._topic = topic
        self._max_messages = max_messages

    def __iter__(self) -> Iterator[Message]:
        count = 0
        while self._queue.qsize() > 0:
            if self._max_messages is not None and count >= self._max_messages:
                return
            raw = self._queue.get_nowait()
            yield Message(topic=self._topic, value=json.loads(raw))
            count += 1


def main() -> None:
    broker = InProcessBroker()
    producer = SimpleProducer(broker)
    for i in range(3):
        producer.send("demo-topic", {"seq": i, "payload": f"event-{i}"})

    consumer = SimpleConsumer(broker, "demo-topic")
    print("Consumed:")
    for msg in consumer:
        print(f"  {msg.topic}: {msg.value}")


if __name__ == "__main__":
    main()
