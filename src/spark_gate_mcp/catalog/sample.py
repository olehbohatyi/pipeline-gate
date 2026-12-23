"""Read a few rows of a dataset for display, with PII masked.

Values come from data files, so they are untrusted: every value becomes a short,
single-line string and only columns declared in the catalog are returned.
"""

from __future__ import annotations

import csv
import json
from collections.abc import Iterator
from itertools import islice
from pathlib import Path
from typing import Any

from spark_gate_mcp.catalog.models import DataFormat, Dataset

MAX_SAMPLE_ROWS = 5
MAX_VALUE_CHARS = 80
PII_MASK = "***"

type SampleRow = dict[str, str | None]


class SampleError(Exception):
    """The data file cannot be read as the catalog describes it. Never quotes data."""


def read_sample(dataset: Dataset, root: Path) -> list[SampleRow]:
    """Return the first rows of a dataset (at most ``MAX_SAMPLE_ROWS``), safe to show."""
    try:
        with (root / dataset.path).open(encoding="utf-8", newline="") as f:
            records = _csv_records(f) if dataset.format is DataFormat.CSV else _json_records(f)
            return [_to_row(dataset, r) for r in islice(records, MAX_SAMPLE_ROWS)]
    except OSError as e:
        raise SampleError(f"cannot read the data file: {e.strerror or type(e).__name__}") from e
    except (ValueError, RecursionError, csv.Error) as e:
        # ValueError covers bad UTF-8 and bad JSON. Its text may quote data, so it is dropped.
        raise SampleError(f"the data file is not valid {dataset.format.value}") from e


def _csv_records(lines: Iterator[str]) -> Iterator[dict[str, Any]]:
    return csv.DictReader(lines, strict=True)


def _json_records(lines: Iterator[str]) -> Iterator[dict[str, Any]]:
    for line in lines:
        if not line.strip():
            continue
        record = json.loads(line)
        if not isinstance(record, dict):
            raise ValueError("expected one object per line")
        yield record


def _to_row(dataset: Dataset, record: dict[str, Any]) -> SampleRow:
    missing = [c.name for c in dataset.columns if c.name not in record and not c.nullable]
    if missing:
        raise SampleError(f"the data file has no value for columns: {', '.join(missing)}")
    return {c.name: _display(record.get(c.name), pii=c.pii) for c in dataset.columns}


def _display(value: Any, *, pii: bool) -> str | None:
    if value is None:
        return None
    if pii:
        return PII_MASK
    text = value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)
    if len(text) > MAX_VALUE_CHARS:
        text = text[: MAX_VALUE_CHARS - 1] + "…"
    # Newlines, control and invisible characters could fake structure around the value.
    return "".join(ch if ch.isprintable() else "\N{REPLACEMENT CHARACTER}" for ch in text)
