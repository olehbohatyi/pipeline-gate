"""Eval cases: what the agent gets, and the reference that it must never see."""

from __future__ import annotations

import csv
import hashlib
import shutil
from collections import Counter
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict

from spark_gate_mcp.sandbox import OutputProfile

CASES_DIR = Path(__file__).resolve().parents[1] / "cases"
VISIBLE = ("catalog", "contracts", "data")  # everything else in a case stays with the runner


class CaseFile(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    type: str
    task: str


@dataclass(frozen=True)
class Case:
    name: str
    type: str
    task: str
    contract: str
    directory: Path

    def copy_visible(self, root: Path) -> None:
        """Make a project root for the server that holds no trace of the reference."""
        for name in VISIBLE:
            shutil.copytree(self.directory / name, root / name)

    def reference(self) -> list[dict[str, str | None]]:
        """The expected rows as text. An empty cell is a null."""
        with (self.directory / "reference.csv").open(newline="", encoding="utf-8") as f:
            return [{k: v or None for k, v in row.items()} for row in csv.DictReader(f)]


def load_cases(directory: Path = CASES_DIR) -> list[Case]:
    cases = []
    for path in sorted(directory.glob("*/case.yaml")):
        about = CaseFile.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))
        [contract] = (path.parent / "contracts").glob("*.yaml")
        cases.append(Case(path.parent.name, about.type, about.task, contract.stem, path.parent))
    return cases


def dataset_hash(directory: Path = CASES_DIR) -> str:
    """One SHA-256 over every file of every case: names and contents."""
    digest = hashlib.sha256()
    for path in sorted(p for p in directory.rglob("*") if p.is_file()):
        if path.name == ".DS_Store" or "__pycache__" in path.parts:
            continue
        content = hashlib.sha256(path.read_bytes()).hexdigest()
        digest.update(f"{path.relative_to(directory).as_posix()}\0{content}\n".encode())
    return digest.hexdigest()


def difference(reference: Sequence[dict[str, str | None]], output: OutputProfile) -> str | None:
    """How an output differs from the reference, ignoring the order of rows and columns."""
    names = [c.name for c in output.columns]
    if output.column_count != len(names) or sorted(names) != sorted(reference[0]):
        return "other columns"
    if output.row_count != len(reference):
        return f"{output.row_count} rows, expected {len(reference)}"
    expected = Counter(tuple(row[n] for n in names) for row in reference)
    wrong = (Counter(tuple(row) for row in output.rows) - expected).total()
    return f"{wrong} of {len(reference)} rows are wrong" if wrong else None
