"""
Reusable, parameterized SPARQL queries against the digital twin graph.
Both a reporting view and the agent layer (agent_langgraph.py) sit on
top of this module -- one source of truth for "how do I ask the twin
for X."

Run directly for a quick smoke test:
    python src/digital_twin.py
    python src/stream_consumer.py
    python src/sparql_library.py
"""
from rdflib import Graph

from _common import banner, DATA_DIR

PREFIX = """
PREFIX mfg: <https://example.org/ontology/manufacturing#>
PREFIX sosa: <http://www.w3.org/ns/sosa/>
PREFIX rdfs: <http://www.w3.org/2000/01/rdf-schema#>
"""


def equipment_by_type(g: Graph, equipment_type: str):
    query = PREFIX + f"""
        SELECT ?label WHERE {{
            ?e a mfg:{equipment_type} ; rdfs:label ?label .
        }} ORDER BY ?label
    """
    return [str(r.label) for r in g.query(query)]


def active_alerts(g: Graph):
    query = PREFIX + """
        SELECT ?equipmentLabel ?value ?severity WHERE {
            ?alert a mfg:Alert ;
                   mfg:concerns ?e ;
                   mfg:raisedBy ?obs ;
                   mfg:severity ?severity .
            ?e rdfs:label ?equipmentLabel .
            ?obs sosa:hasSimpleResult ?value .
        } ORDER BY DESC(?severity)
    """
    return [
        {"equipment": str(r.equipmentLabel), "value": float(r.value), "severity": int(r.severity)}
        for r in g.query(query)
    ]


def cell_health_summary(g: Graph):
    query = PREFIX + """
        SELECT ?cellLabel (COUNT(DISTINCT ?e) AS ?equipmentCount)
               (COUNT(DISTINCT ?alert) AS ?activeAlerts)
        WHERE {
            ?e mfg:partOfCell ?cell .
            ?cell rdfs:label ?cellLabel .
            OPTIONAL { ?alert mfg:concerns ?e . }
        } GROUP BY ?cellLabel ORDER BY ?cellLabel
    """
    return [
        {
            "cell": str(r.cellLabel),
            "equipment_count": int(r["equipmentCount"]),
            "active_alerts": int(r["activeAlerts"]),
        }
        for r in g.query(query)
    ]


def latest_observation_for_sensor(g: Graph, sensor_id: str):
    query = PREFIX + f"""
        SELECT ?value ?ts WHERE {{
            ?obs sosa:madeBySensor mfg:{sensor_id} ;
                 sosa:hasSimpleResult ?value ;
                 sosa:resultTime ?ts .
        }} ORDER BY DESC(?ts) LIMIT 1
    """
    rows = list(g.query(query))
    if not rows:
        return None
    r = rows[0]
    return {"value": float(r.value), "observed_at": str(r.ts)}


def main() -> None:
    banner("SPARQL query library smoke test")
    g = Graph().parse(DATA_DIR / "digital_twin_streamed.ttl", format="turtle")

    print("Robots:", equipment_by_type(g, "Robot"))
    print("Active alerts:", active_alerts(g))
    print("Cell health summary:", cell_health_summary(g))
    print("Latest reading, VIB-R101:", latest_observation_for_sensor(g, "VIB-R101"))


if __name__ == "__main__":
    main()
