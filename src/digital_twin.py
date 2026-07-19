"""
Build the static skeleton of the digital twin: one work cell, its
equipment, and each piece of equipment's sensor(s) -- everything that's
true about the plant *before* any telemetry arrives. Streamed
observations (stream_consumer.py) attach to this skeleton via
sosa:madeBySensor / sosa:hasFeatureOfInterest.

Run:
    python src/digital_twin.py
"""
from rdflib import Graph, Literal, RDF, RDFS, XSD

from _common import banner, MFG, SOSA, DATA_DIR, ONTOLOGY_PATH

CELL = MFG.CellA

# id, type, sensor_id, sensor_type, unit, normal_low, normal_high
EQUIPMENT = [
    ("Robot101", "Robot", "VIB-R101", "VibrationSensor", "mm/s", 1.0, 5.0),
    ("ConveyorBelt102", "ConveyorBelt", "CUR-C102", "CurrentSensor", "A", 2.0, 8.0),
    ("CNCMachine103", "CNCMachine", "TEMP-N103", "TemperatureSensor", "C", 30.0, 75.0),
    ("Motor104", "Motor", "CUR-M104", "CurrentSensor", "A", 3.0, 12.0),
]


def load_ontology() -> Graph:
    g = Graph()
    g.bind("mfg", MFG)
    g.bind("sosa", SOSA)
    g.parse(ONTOLOGY_PATH, format="turtle")
    return g


def build_static_twin(g: Graph) -> Graph:
    g.add((CELL, RDF.type, MFG.WorkCell))
    g.add((CELL, RDFS.label, Literal("Cell A")))

    for eq_id, eq_type, sensor_id, sensor_type, unit, lo, hi in EQUIPMENT:
        equipment = MFG[eq_id]
        sensor = MFG[sensor_id]

        g.add((equipment, RDF.type, MFG[eq_type]))
        g.add((equipment, RDFS.label, Literal(eq_id)))
        g.add((equipment, MFG.partOfCell, CELL))

        g.add((sensor, RDF.type, MFG[sensor_type]))
        g.add((sensor, RDFS.label, Literal(sensor_id)))
        # NOTE: pass the value as a string, not a Python float. rdflib
        # only routes string input through its XSD decimal parser (which
        # yields a real decimal.Decimal), matching what pyshacl's
        # DatatypeConstraintComponent expects; a raw float is stored
        # as-is and fails an `isinstance(value, Decimal)` check.
        g.add((sensor, MFG.normalRangeLow, Literal(str(lo), datatype=XSD.decimal)))
        g.add((sensor, MFG.normalRangeHigh, Literal(str(hi), datatype=XSD.decimal)))

        # SOSA's own relationships, reused as-is.
        g.add((equipment, SOSA.hosts, sensor))
        g.add((sensor, SOSA.isHostedBy, equipment))

    return g


def main() -> None:
    banner("Building the static digital twin skeleton")
    g = load_ontology()
    ontology_triples = len(g)
    build_static_twin(g)

    out_path = DATA_DIR / "digital_twin_static.ttl"
    g.serialize(destination=str(out_path), format="turtle")
    print(f"Ontology axioms: {ontology_triples} triples")
    print(f"Total after adding {len(EQUIPMENT)} equipment + sensors: {len(g)} triples")
    print(f"Saved to {out_path}")


if __name__ == "__main__":
    main()
