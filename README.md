# Manufacturing Semantic Digital Twin

A streaming digital twin for manufacturing equipment: a **SOSA/SSN-aligned
OWL ontology**, telemetry ingested off a Kafka topic, **real-time SHACL
validation** (including a SHACL-SPARQL constraint that checks each
reading against its own sensor's operating envelope), and a
**LangGraph agent** that answers operator questions grounded in the
resulting graph.

This is project 3 of a 3-part portfolio. See also:

- [`semantics-ontology-tutorial`](../semantics-ontology-tutorial) — the foundational concepts this project applies
- [`lng-plant-ontology-kg`](../lng-plant-ontology-kg) — a batch-oriented sibling: custom ontology, SPARQL-UPDATE rule engine, template NL agent

## What's different from project 2

Project 2 is deliberately batch and bespoke: a hand-designed ontology,
CSV ETL, and predictive-maintenance rules as SPARQL `UPDATE`. This
project is deliberately **streaming and standards-aligned**, to show
both approaches:

| | lng-plant-ontology-kg | manufacturing-semantic-digital-twin |
|---|---|---|
| Ontology | bespoke domain model | extends **W3C SOSA/SSN** (`sosa:Sensor`, `sosa:Observation`, `sosa:Platform`, `sosa:FeatureOfInterest`) |
| Ingestion | batch CSV ETL | simulated **Kafka** stream, one event at a time |
| Anomaly detection | SPARQL `UPDATE` rules (derive new facts) | SHACL-SPARQL constraint (flag violations directly, in real time) |
| Agent orchestration | hand-rolled template matcher | **LangGraph** `StateGraph` with explicit nodes/edges |

## Ontology: extending a standard instead of reinventing one

```mermaid
classDiagram
    class `sosa:Platform`
    class `sosa:FeatureOfInterest`
    class `sosa:Sensor`
    class `sosa:Observation`
    class `sosa:ObservableProperty`
    class Equipment
    class Robot
    class ConveyorBelt
    class CNCMachine
    class Motor
    class WorkCell
    class VibrationSensor
    class TemperatureSensor
    class CurrentSensor
    class FailureMode
    class Alert

    `sosa:Platform` <|-- Equipment
    `sosa:FeatureOfInterest` <|-- Equipment
    Equipment <|-- Robot
    Equipment <|-- ConveyorBelt
    Equipment <|-- CNCMachine
    Equipment <|-- Motor
    `sosa:Sensor` <|-- VibrationSensor
    `sosa:Sensor` <|-- TemperatureSensor
    `sosa:Sensor` <|-- CurrentSensor

    Equipment "many" --> "1" WorkCell : partOfCell
    Equipment "1" ..> "many" `sosa:Sensor` : sosa:hosts
    `sosa:Sensor` "1" ..> "many" `sosa:Observation` : sosa:madeSensorObservation
    `sosa:Observation` "many" ..> "1" Equipment : sosa:hasFeatureOfInterest
    Alert --> `sosa:Observation` : raisedBy
    Alert --> Equipment : concerns
    Equipment --> FailureMode : hasFailureMode

    note for Equipment "mfg: classes reuse SOSA's own\nPlatform / FeatureOfInterest terms\nrather than redefining them"
```

Only what SOSA doesn't already cover — the equipment taxonomy, work
cells, failure modes, alerts — is defined locally in the `mfg:`
namespace. Everything else (`sosa:hosts`, `sosa:madeBySensor`,
`sosa:hasFeatureOfInterest`, `sosa:hasSimpleResult`, `sosa:resultTime`)
is the standard vocabulary, unmodified. Full definition:
[`ontology/manufacturing_ontology.ttl`](ontology/manufacturing_ontology.ttl).

## Streaming architecture

```mermaid
flowchart LR
    subgraph Producer
        A[stream_producer.py<br/>simulated equipment telemetry]
    end
    subgraph Broker["Kafka topic: equipment-telemetry"]
        B[(in-process simulator<br/>kafka_sim.py — default)]
        B2[(real Kafka<br/>docker/docker-compose.yml — optional)]
    end
    subgraph Consumer
        C[stream_consumer.py]
        D[(Digital Twin Graph)]
        E[Real-time SHACL check<br/>incl. SPARQL threshold constraint]
    end
    F[mfg:Alert individuals]
    G[LangGraph Agent] --> H[Operator]

    A --> B
    A -.optional.-> B2
    B --> C
    B2 -.optional.-> C
    C -->|map event to sosa:Observation| D
    D --> E
    E -->|violation on this Observation| F
    F --> D
    D -->|SPARQL query| G

    style D fill:#4c6ef5,color:#fff
    style E fill:#e8590c,color:#fff
    style G fill:#12b886,color:#fff
```

The producer/consumer interfaces (`.send()`, iterating yields
`.value`) are the same whether the topic is
[`kafka_sim.py`](src/kafka_sim.py)'s in-process queue or a real broker
via [`real_kafka_producer.py`](src/real_kafka_producer.py) /
[`real_kafka_consumer.py`](src/real_kafka_consumer.py) — swapping
backends doesn't change `stream_producer.produce_events()` or
`stream_consumer.process_stream()` at all.

## Real-time SHACL validation

```mermaid
sequenceDiagram
    participant Kafka as Kafka topic
    participant Consumer as stream_consumer.py
    participant Twin as Digital Twin Graph
    participant SHACL as pySHACL (incl. SPARQL constraint)

    Kafka->>Consumer: {"sensor_id": "VIB-R101", "value": 6.71, ...}
    Consumer->>Twin: add sosa:Observation<br/>(hasSimpleResult, resultTime,<br/>madeBySensor, hasFeatureOfInterest)
    Consumer->>SHACL: validate(Twin, shapes)
    Note over SHACL: sh:SPARQLConstraint compares value<br/>to *this sensor's own* mfg:normalRangeHigh
    SHACL-->>Consumer: violation, focusNode = this Observation
    Consumer->>Twin: add mfg:Alert (raisedBy, concerns, severity)
    Note over Consumer: printed immediately, not batched
```

The SPARQL constraint lives in
[`shapes/manufacturing_shapes.ttl`](shapes/manufacturing_shapes.ttl) —
each sensor's normal range is itself graph data
(`mfg:normalRangeLow`/`High`), not a hardcoded Python threshold, so the
same shape validates every sensor type without per-type branching.

## LangGraph agent

```mermaid
flowchart LR
    START((START)) --> classify[classify<br/>question -> intent + params]
    classify --> run_query[run_query<br/>call sparql_library.py]
    run_query --> format_answer[format_answer<br/>build NL response]
    format_answer --> END((END))
```

`classify` is a deterministic template matcher by default (zero API
keys needed to run this repo). `build_llm_classify_node()` in
[`src/agent_langgraph.py`](src/agent_langgraph.py) shows exactly where
a real tool-calling model (e.g. Claude via the Anthropic API) would
replace it — `run_query` and `format_answer` never change, because they
only ever consume the `(intent, params)` contract `classify` produces.
That boundary is what keeps answers grounded in the graph regardless of
which model, or no model at all, sits in that node.

## Getting started

### Prerequisites

- Python 3.10+
- Docker + Docker Compose (only if you want the real-Kafka path)

### Setup

```bash
git clone <this-repo-url>
cd manufacturing-semantic-digital-twin
python -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

### Run the full pipeline (simulated Kafka, no Docker needed)

```bash
python run_demo.py
```

This builds the static twin, streams simulated telemetry through it
with real-time SHACL checks, queries it, and asks the LangGraph agent
a few questions — printing each stage's output as it happens.

### Run a single stage

```bash
python src/digital_twin.py       # build the static equipment/sensor skeleton
python src/stream_consumer.py    # runs stream_producer.py internally, then streams + validates
python src/sparql_library.py
python src/agent_langgraph.py "are there any active alerts?"
```

### Optional: run against a real Kafka broker

```bash
pip install -r requirements-real-kafka.txt
docker compose -f docker/docker-compose.yml up -d

python src/digital_twin.py
python src/real_kafka_producer.py
python src/real_kafka_consumer.py

docker compose -f docker/docker-compose.yml down -v
```

### Run the test suite

```bash
pytest -v
```

## Project structure

```
manufacturing-semantic-digital-twin/
├── ontology/
│   └── manufacturing_ontology.ttl   # SOSA/SSN-aligned OWL ontology
├── shapes/
│   └── manufacturing_shapes.ttl     # SHACL shapes incl. SPARQL threshold constraint
├── src/
│   ├── digital_twin.py              # static equipment/sensor skeleton
│   ├── kafka_sim.py                 # in-process Kafka-shaped broker (default)
│   ├── stream_producer.py           # simulated telemetry event generator
│   ├── stream_consumer.py           # event -> RDF -> real-time SHACL check -> Alert
│   ├── real_kafka_producer.py       # same producer logic, real Kafka backend
│   ├── real_kafka_consumer.py       # same consumer logic, real Kafka backend
│   ├── sparql_library.py            # reusable canned queries
│   └── agent_langgraph.py           # LangGraph StateGraph agent
├── docker/
│   └── docker-compose.yml           # single-node KRaft Kafka broker
├── tests/                           # pytest suite covering the full pipeline
├── data/                            # generated .ttl graphs (git-ignored)
├── run_demo.py                      # runs the simulated pipeline end to end
├── requirements.txt
└── requirements-real-kafka.txt      # only needed for the real-Kafka path
```

## Tech stack

| Concern              | Library     |
|-----------------------|-------------|
| RDF graphs & SPARQL    | [rdflib](https://rdflib.readthedocs.io/) |
| SHACL validation (incl. SPARQL constraints) | [pyshacl](https://github.com/RDFLib/pySHACL) |
| Agent orchestration    | [LangGraph](https://langchain-ai.github.io/langgraph/) |
| Streaming (optional)   | [kafka-python](https://kafka-python.readthedocs.io/) + [Apache Kafka](https://kafka.apache.org/) (KRaft mode) |
| Testing                | [pytest](https://docs.pytest.org/) |

## Scaling to real infra

This repo optimizes for "clone and run in five minutes," which means a
few simplifications worth naming explicitly:

- **Re-validating the whole graph per message** (`stream_consumer.py`)
  is fine at demo scale but wouldn't be the production approach at high
  throughput — a real deployment would use incremental/rule-based
  validation or push this into a graph database with continuous query
  support (e.g. a SHACL-aware triple store, or promoting the
  SPARQL-SPARQL constraint into a streaming rules engine).
- **The in-process Kafka simulator** exists so the default path needs
  no infrastructure; `real_kafka_producer.py` / `real_kafka_consumer.py`
  show the same logic against an actual broker with no changes to
  `stream_producer.produce_events()` or `stream_consumer.process_stream()`.

## License

[MIT](LICENSE)

---


### Thank you for reading

#### Please consider giving a star if you find the repo useful. Thank you.

---

### **AUTHOR'S BACKGROUND**
### Author's Name:  Emmanuel Oyekanlu
```
Skillset:   I have experience spanning several years in data science, enterprise AI architecture and solutions, developing scalable enterprise data pipelines,
enterprise solution architecture, architecting enterprise systems data and AI applications,
software and AI solution design and deployments, data engineering, industrial intelligent vision systems, high performance computing (GPU, CUDA), machine learning,
NLP, Agentic-AI and LLM applications as well as deploying scalable solutions (apps) on-prem and in the cloud.

I can be reached through: manuelbomi@yahoo.com

Publications:  https://scholar.google.com/citations?user=S-jTMfkAAAAJ&hl=en
LinkedIn:  https://www.linkedin.com/in/emmanuel-oyekanlu-6ba98616
Github:  https://github.com/manuelbomi

```
[![Icons](https://skillicons.dev/icons?i=aws,azure,gcp,scala,mongodb,redis,cassandra,kafka,anaconda,matlab,nodejs,django,py,c,anaconda,git,github,mysql,docker,kubernetes&theme=dark)](https://skillicons.dev)



