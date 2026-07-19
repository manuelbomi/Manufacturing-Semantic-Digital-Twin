"""
A LangGraph agent over the digital twin -- the orchestration pattern
requested by "deep familiarity with agent frameworks (LangGraph, CrewAI,
or custom orchestration)": a real `StateGraph` with explicit nodes and
edges, not a single monolithic function.

    classify -> run_query -> format_answer

`classify` is a deterministic template matcher by default, so the whole
graph runs with **no API key**. To make this a genuine LLM agent, swap
just that node for a call to a tool-calling model (see
`build_llm_classify_node` below for the shape) -- `run_query` and
`format_answer` don't need to change, because they only ever consume the
(intent, params) contract `classify` produces, never the raw model
output directly. That boundary is what keeps the agent's answers
grounded regardless of which model -- or no model at all -- sits in the
classify node.

Run:
    python src/digital_twin.py
    python src/stream_consumer.py
    python src/agent_langgraph.py "are there any active alerts?"
"""
import re
import sys
from typing import TypedDict

from langgraph.graph import StateGraph, START, END
from rdflib import Graph

from _common import banner, DATA_DIR
import sparql_library as sql

AGENT_SYSTEM_PROMPT = """\
You are a manufacturing operations assistant backed by a live digital
twin knowledge graph. You have tools for equipment lookup, active
alerts, and cell health -- never answer from memory. If a tool returns
no rows, say so explicitly; do not speculate about equipment condition.
"""


class TwinAgentState(TypedDict, total=False):
    question: str
    intent: str
    params: dict
    result: object
    answer: str


def classify(state: TwinAgentState) -> TwinAgentState:
    """Deterministic stand-in for an LLM tool-call classification step."""
    q = state["question"].lower()

    if "alert" in q or "at risk" in q or "anomal" in q:
        return {"intent": "active_alerts", "params": {}}

    if "health" in q:
        return {"intent": "cell_health", "params": {}}

    m = re.search(r"(robot|conveyorbelt|cncmachine|motor)s?\b", q)
    if m:
        type_map = {
            "robot": "Robot",
            "conveyorbelt": "ConveyorBelt",
            "cncmachine": "CNCMachine",
            "motor": "Motor",
        }
        return {"intent": "by_type", "params": {"equipment_type": type_map[m.group(1)]}}

    return {"intent": "unknown", "params": {}}


def build_llm_classify_node(anthropic_client, model="claude-sonnet-5"):
    """Not used by default. Shows how you'd replace `classify` with a
    real tool-calling model without touching the rest of the graph --
    the model must still emit one of the same (intent, params) shapes."""

    def _llm_classify(state: TwinAgentState) -> TwinAgentState:
        response = anthropic_client.messages.create(
            model=model,
            system=AGENT_SYSTEM_PROMPT,
            max_tokens=200,
            messages=[{"role": "user", "content": state["question"]}],
            tools=[...],  # define tool schemas mirroring sparql_library.py's functions
        )
        raise NotImplementedError("Wire up tool-call parsing for your chosen model/SDK.")

    return _llm_classify


def make_run_query_node(g: Graph):
    def run_query(state: TwinAgentState) -> TwinAgentState:
        intent, params = state["intent"], state["params"]
        if intent == "active_alerts":
            return {"result": sql.active_alerts(g)}
        if intent == "cell_health":
            return {"result": sql.cell_health_summary(g)}
        if intent == "by_type":
            return {"result": sql.equipment_by_type(g, params["equipment_type"])}
        return {"result": None}

    return run_query


def format_answer(state: TwinAgentState) -> TwinAgentState:
    intent, result = state["intent"], state["result"]

    if intent == "active_alerts":
        if not result:
            return {"answer": "No active alerts on the digital twin right now."}
        parts = [f"{r['equipment']} (value {r['value']}, severity {r['severity']})" for r in result]
        return {"answer": "Active alerts: " + "; ".join(parts) + "."}

    if intent == "cell_health":
        parts = [f"{r['cell']}: {r['active_alerts']}/{r['equipment_count']} equipment alerting" for r in result]
        return {"answer": "Cell health: " + "; ".join(parts) + "."}

    if intent == "by_type":
        if not result:
            return {"answer": "No equipment of that type found on the twin."}
        return {"answer": "Equipment: " + ", ".join(result) + "."}

    return {"answer": "I don't have a way to answer that yet."}


def build_graph(g: Graph):
    graph = StateGraph(TwinAgentState)
    graph.add_node("classify", classify)
    graph.add_node("run_query", make_run_query_node(g))
    graph.add_node("format_answer", format_answer)

    graph.add_edge(START, "classify")
    graph.add_edge("classify", "run_query")
    graph.add_edge("run_query", "format_answer")
    graph.add_edge("format_answer", END)

    return graph.compile()


def _load_graph() -> Graph:
    path = DATA_DIR / "digital_twin_streamed.ttl"
    if not path.exists():
        path = DATA_DIR / "digital_twin_static.ttl"
    return Graph().parse(path, format="turtle")


def main() -> None:
    banner("LangGraph agent over the digital twin")
    g = _load_graph()
    app = build_graph(g)

    if len(sys.argv) > 1:
        question = " ".join(sys.argv[1:])
        result = app.invoke({"question": question})
        print(f"Q: {question}")
        print(f"A: {result['answer']}")
        return

    for question in [
        "Are there any active alerts?",
        "What is the health of the cell?",
        "What robots do we have?",
    ]:
        result = app.invoke({"question": question})
        print(f"\nQ: {question}")
        print(f"A: {result['answer']}")


if __name__ == "__main__":
    main()
