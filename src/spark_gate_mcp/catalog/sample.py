"""Read a few rows of a dataset for display, and mask PII in any text shown to the agent.

Values come from data files, so they are untrusted: every value becomes a short,
single-line string and only columns declared in the catalog are returned.
"""

from __future__ import annotations

import csv
import json
import re
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from itertools import islice
from pathlib import Path
from typing import Any

from spark_gate_mcp.catalog.models import DataFormat, Dataset

MAX_SAMPLE_ROWS = 5
MAX_VALUE_CHARS = 80
PII_MASK = "***"
MIN_PARTIAL_CHARS = 4  # shorter PII values are masked only when they are the whole text

type SampleRow = dict[str, str | None]


class SampleError(Exception):
    """The data file cannot be read as the catalog describes it. Never quotes data."""


def read_sample(dataset: Dataset, root: Path) -> list[SampleRow]:
    """Return the first rows of a dataset (at most ``MAX_SAMPLE_ROWS``), safe to show."""
    with _records(dataset, root) as records:
        return [_to_row(dataset, r) for r in islice(records, MAX_SAMPLE_ROWS)]


class PiiMask:
    """Masks the PII values of some datasets wherever they appear in a text.

    Knows the values as stored, in any letter case. A value the code has changed, such as
    a phone number without its dashes, is not recognised.
    """

    def __init__(self, datasets: Iterable[Dataset], root: Path) -> None:
        """Read every PII value of the datasets. Raises :class:`SampleError`."""
        values: set[str] = set()
        self.columns: set[str] = set()
        for ds in datasets:
            if not ds.pii_columns:
                continue
            self.columns.update(ds.pii_columns)
            with _records(ds, root) as records:
                for record in records:
                    found = (record.get(c) for c in ds.pii_columns)
                    values.update(_as_text(v).strip().casefold() for v in found if v is not None)
        values.discard("")
        # Longest first, so that a value inside another one does not leave the rest visible.
        self._values = sorted(values, key=len, reverse=True)

    def __call__(self, text: str) -> str:
        folded = text.casefold()
        for value in self._values:
            if value in folded:
                if len(value) < MIN_PARTIAL_CHARS and value != folded.strip():
                    continue  # "de" inside a word says nothing
                if len(folded) != len(text):  # positions no longer match: hide it all
                    return PII_MASK
                text = re.sub(re.escape(value), PII_MASK, text, flags=re.IGNORECASE)
                folded = text.casefold()
                if value in folded:  # case rules that re does not know
                    return PII_MASK
        return text


@contextmanager
def _records(dataset: Dataset, root: Path) -> Iterator[Iterator[dict[str, Any]]]:
    try:
        with (root / dataset.path).open(encoding="utf-8", newline="") as f:
            yield _csv_records(f) if dataset.format is DataFormat.CSV else _json_records(f)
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
    return safe_text(_as_text(value))


def _as_text(value: Any) -> str:
    return value if isinstance(value, str) else json.dumps(value, ensure_ascii=False)


def safe_text(text: str, limit: int = MAX_VALUE_CHARS) -> str:
    """Make untrusted text short, single-line and printable."""
    if len(text) > limit:
        text = text[: limit - 1] + "…"
    # Newlines, control and invisible characters could fake structure around the value.
    return "".join(ch if ch.isprintable() else "\N{REPLACEMENT CHARACTER}" for ch in text)
