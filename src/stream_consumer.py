"""
Consumes telemetry events one at a time and, for each one:

  1. maps it onto a sosa:Observation individual attached to the static
     digital twin (sosa:madeBySensor, sosa:hasFeatureOfInterest);
  2. immediately validates the *updated* graph against the SHACL shapes,
     including the SPARQL-based constraint that compares the reading to
     its sensor's own normal range;
  3. if that specific observation is the shape's focus node in a
     violation, raises a mfg:Alert right away.

This is the "real time" half of the digital twin: rather than batch-
validating a day's worth of readings after the fact, each event is
checked against the graph the moment it lands. Re-validating the whole
graph on every message is a demo-scale simplification (see the README's
"Scaling to real infra" note) -- it's the semantics, not the
throughput, that this project is demonstrating.

Run:
    python src/digital_twin.py
    python src/stream_consumer.py   # (also runs stream_producer.py first)
"""
from rdflib import Graph, Literal, RDF, XSD
from pyshacl import validate

from _common import banner, MFG, SOSA, SHAPES_PATH, DATA_DIR
from kafka_sim import InProcessBroker, SimpleProducer, SimpleConsumer
from stream_producer import TOPIC, produce_events

SH = "http://www.w3.org/ns/shacl#"


def _severity_for(value: float, high: float) -> int:
    return 5 if value > high * 1.4 else 3


def process_stream(g: Graph, shapes_graph: Graph, messages) -> list[dict]:
    """`messages` is any iterable of objects with a `.value` dict --
    kafka_sim.SimpleConsumer and real_kafka_consumer.py's
    KafkaConsumer adapter both satisfy this, so this function doesn't
    care which broker (simulated or real) produced the stream."""
    alerts = []

    for i, msg in enumerate(messages):
        event = msg.value
        obs = MFG[f"obs_{i}"]
        sensor = MFG[event["sensor_id"]]
        equipment = MFG[event["equipment_id"]]

        g.add((obs, RDF.type, SOSA.Observation))
        # str(...) here for the same reason as digital_twin.py's thresholds:
        # rdflib must parse the lexical string to get a real Decimal value,
        # which is what pyshacl's datatype check requires.
        g.add((obs, SOSA.hasSimpleResult, Literal(str(event["value"]), datatype=XSD.decimal)))
        g.add((obs, SOSA.resultTime, Literal(event["timestamp"], datatype=XSD.dateTime)))
        g.add((obs, SOSA.madeBySensor, sensor))
        g.add((obs, SOSA.hasFeatureOfInterest, equipment))

        conforms, results_graph, _ = validate(g, shacl_graph=shapes_graph)
        violated = not conforms and _focus_node_has_violation(results_graph, obs)

        print(f"  [{event['timestamp']}] {event['sensor_id']} = {event['value']} {event['unit']}"
              + ("  <-- OUT OF RANGE" if violated else ""))

        if violated:
            hi = next(g.objects(sensor, MFG.normalRangeHigh))
            alert = MFG[f"alert_{i}"]
            severity = _severity_for(event["value"], float(hi))
            g.add((alert, RDF.type, MFG.Alert))
            g.add((alert, MFG.raisedBy, obs))
            g.add((alert, MFG.concerns, equipment))
            g.add((alert, MFG.severity, Literal(severity, datatype=XSD.integer)))
            alerts.append(
                {
                    "equipment": event["equipment_id"],
                    "sensor": event["sensor_id"],
                    "value": event["value"],
                    "severity": severity,
                }
            )

    return alerts


def _focus_node_has_violation(results_graph: Graph, node) -> bool:
    from rdflib import URIRef

    focus_node_pred = URIRef(SH + "focusNode")
    return (None, focus_node_pred, node) in results_graph


def main() -> None:
    banner("Streaming consumer: telemetry -> RDF -> real-time SHACL check")

    g = Graph().parse(DATA_DIR / "digital_twin_static.ttl", format="turtle")
    shapes_graph = Graph().parse(SHAPES_PATH, format="turtle")

    broker = InProcessBroker()
    producer = SimpleProducer(broker)
    n = produce_events(producer)
    print(f"Producer published {n} events onto '{TOPIC}'.\n")

    consumer = SimpleConsumer(broker, TOPIC)
    alerts = process_stream(g, shapes_graph, consumer)

    out_path = DATA_DIR / "digital_twin_streamed.ttl"
    g.serialize(destination=str(out_path), format="turtle")
    print(f"\nSaved twin with streamed observations to {out_path}")

    print(f"\n{len(alerts)} real-time alert(s) raised:")
    for a in alerts:
        print(f"  {a['equipment']} ({a['sensor']}={a['value']}) severity={a['severity']}")


if __name__ == "__main__":
    main()
