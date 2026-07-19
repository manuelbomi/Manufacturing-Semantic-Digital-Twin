"""Shared paths, namespaces, and helpers used across the pipeline."""
from pathlib import Path

from rdflib import Namespace

ROOT = Path(__file__).resolve().parent.parent
ONTOLOGY_PATH = ROOT / "ontology" / "manufacturing_ontology.ttl"
SHAPES_PATH = ROOT / "shapes" / "manufacturing_shapes.ttl"
DATA_DIR = ROOT / "data"
DATA_DIR.mkdir(exist_ok=True)

MFG = Namespace("https://example.org/ontology/manufacturing#")
SOSA = Namespace("http://www.w3.org/ns/sosa/")


def banner(title: str) -> None:
    line = "=" * len(title)
    print(f"\n{line}\n{title}\n{line}")
