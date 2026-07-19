import pytest
from rdflib import Graph
from pyshacl import validate

import digital_twin as twin
from _common import SHAPES_PATH
from kafka_sim import InProcessBroker, SimpleProducer, SimpleConsumer
from stream_producer import produce_events, TOPIC
from stream_consumer import process_stream
import sparql_library as sql
from agent_langgraph import build_graph, classify


@pytest.fixture(scope="module")
def static_twin() -> Graph:
    g = twin.load_ontology()
    twin.build_static_twin(g)
    return g


@pytest.fixture(scope="module")
def streamed_twin(static_twin) -> tuple[Graph, list[dict]]:
    g = Graph()
    g += static_twin
    shapes_graph = Graph().parse(SHAPES_PATH, format="turtle")

    broker = InProcessBroker()
    producer = SimpleProducer(broker)
    produce_events(producer)

    consumer = SimpleConsumer(broker, TOPIC)
    alerts = process_stream(g, shapes_graph, consumer)
    return g, alerts


def test_kafka_sim_roundtrip():
    broker = InProcessBroker()
    producer = SimpleProducer(broker)
    producer.send("t", {"a": 1})
    producer.send("t", {"a": 2})

    consumer = SimpleConsumer(broker, "t")
    values = [msg.value for msg in consumer]
    assert values == [{"a": 1}, {"a": 2}]


def test_static_twin_has_expected_equipment(static_twin):
    labels = sql.equipment_by_type(static_twin, "Robot")
    assert labels == ["Robot101"]


def test_shacl_conforms_on_static_twin_alone(static_twin):
    shapes = Graph().parse(SHAPES_PATH, format="turtle")
    conforms, _, report = validate(static_twin, shacl_graph=shapes)
    assert conforms, report


def test_streaming_catches_injected_anomalies(streamed_twin):
    g, alerts = streamed_twin
    flagged = {a["equipment"] for a in alerts}
    # stream_producer.py injects breaches on VIB-R101 (-> Robot101)
    # and TEMP-N103 (-> CNCMachine103).
    assert "Robot101" in flagged
    assert "CNCMachine103" in flagged
    assert "ConveyorBelt102" not in flagged


def test_active_alerts_query_matches_streamed_findings(streamed_twin):
    g, alerts = streamed_twin
    queried = sql.active_alerts(g)
    assert len(queried) == len(alerts)
    assert {a["equipment"] for a in queried} == {a["equipment"] for a in alerts}


def test_cell_health_summary_counts(streamed_twin):
    g, _ = streamed_twin
    summary = sql.cell_health_summary(g)
    assert len(summary) == 1
    assert summary[0]["equipment_count"] == 4
    assert summary[0]["active_alerts"] >= 1


def test_agent_classify_intents():
    assert classify({"question": "are there any active alerts?"})["intent"] == "active_alerts"
    assert classify({"question": "what robots do we have?"})["intent"] == "by_type"
    assert classify({"question": "how healthy is the cell?"})["intent"] == "cell_health"
    assert classify({"question": "what's the weather?"})["intent"] == "unknown"


def test_agent_graph_answers_grounded_in_twin(streamed_twin):
    g, _ = streamed_twin
    app = build_graph(g)
    result = app.invoke({"question": "Are there any active alerts?"})
    assert "Robot101" in result["answer"]
