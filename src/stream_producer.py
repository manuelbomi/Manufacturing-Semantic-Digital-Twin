"""
Simulates equipment telemetry arriving on a Kafka topic. Each sensor
from digital_twin.py emits a handful of readings; two are intentionally
seeded outside their sensor's normal range so the streaming consumer's
real-time SHACL check has genuine anomalies to catch.

Run (as part of the pipeline, via run_demo.py, or standalone against a
throwaway broker):
    python src/stream_producer.py
"""
import random
from datetime import datetime, timedelta, timezone

from _common import banner
from kafka_sim import InProcessBroker, SimpleProducer
from digital_twin import EQUIPMENT

random.seed(7)

TOPIC = "equipment-telemetry"
READINGS_PER_SENSOR = 4
START_TIME = datetime(2026, 7, 15, 8, 0, tzinfo=timezone.utc)

# sensor_id -> inject a breach on its final reading
INJECTED_ANOMALIES = {"VIB-R101", "TEMP-N103"}


def produce_events(producer: SimpleProducer) -> int:
    count = 0
    for eq_id, eq_type, sensor_id, sensor_type, unit, lo, hi in EQUIPMENT:
        for i in range(READINGS_PER_SENSOR):
            ts = START_TIME + timedelta(minutes=15 * i)
            is_last = i == READINGS_PER_SENSOR - 1
            if is_last and sensor_id in INJECTED_ANOMALIES:
                value = round(hi * random.uniform(1.25, 1.5), 2)
            else:
                value = round(random.uniform(lo, hi), 2)

            producer.send(
                TOPIC,
                {
                    "sensor_id": sensor_id,
                    "equipment_id": eq_id,
                    "value": value,
                    "unit": unit,
                    "timestamp": ts.isoformat(),
                },
            )
            count += 1
    producer.flush()
    return count


def main() -> None:
    banner("Producing simulated equipment telemetry")
    broker = InProcessBroker()
    producer = SimpleProducer(broker)
    n = produce_events(producer)
    print(f"Published {n} telemetry events to topic '{TOPIC}'.")
    print(f"Injected anomalies on sensors: {sorted(INJECTED_ANOMALIES)}")
    return broker


if __name__ == "__main__":
    main()
