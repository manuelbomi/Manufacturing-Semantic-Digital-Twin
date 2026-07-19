#!/usr/bin/env python
"""
Run the full pipeline end to end: build the static digital twin,
stream simulated telemetry through it with real-time SHACL validation,
inspect it via the SPARQL query library, then ask the LangGraph agent
a few questions grounded in the result.

Usage:
    python run_demo.py
"""
import runpy
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent / "src"
sys.path.insert(0, str(SRC))

STEPS = [
    "digital_twin",
    "stream_consumer",   # also runs stream_producer.py internally
    "sparql_library",
    "agent_langgraph",
]

if __name__ == "__main__":
    for name in STEPS:
        runpy.run_module(name, run_name="__main__")
    print("\nPipeline complete: static twin -> streamed telemetry -> "
          "real-time SHACL alerts -> grounded LangGraph Q&A.")
