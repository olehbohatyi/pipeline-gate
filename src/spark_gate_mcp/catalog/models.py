"""Pydantic models for catalog entries and output contracts.

Both are written by humans and read-only for the agent. Models forbid unknown keys so
a typo such as ``nulable`` fails loudly instead of being ignored.
"""

from __future__ import annotations

import re
from enum import StrEnum
from pathlib import PurePosixPath
from typing import Annotated, Self

from pydantic import AfterValidator, BaseModel, ConfigDict, Field, model_validator

SIMPLE_TYPES = ("string", "int", "bigint", "double", "boolean", "date", "timestamp")
_DECIMAL_RE = re.compile(r"^decimal\((\d+),(\d+)\)$")
IDENTIFIER_RE = re.compile(r"^[a-z][a-z0-9_]*$")
_REF_RE = re.compile(r"^([a-z][a-z0-9_]*)\.([a-z][a-z0-9_]*)$")
_OUTPUT_EXPR_RE = re.compile(r"^(sum|count)\((\*|[a-z][a-z0-9_]*)\)$")
_SOURCE_EXPR_RE = re.compile(r"^(sum|count)\(([a-z][a-z0-9_]*)\.(\*|[a-z][a-z0-9_]*)\)$")


def _check_type(value: str) -> str:
    if value in SIMPLE_TYPES:
        return value
    m = _DECIMAL_RE.match(value)
    if m:
        precision, scale = int(m.group(1)), int(m.group(2))
        if 1 <= precision <= 38 and scale <= precision:
            return value
        raise ValueError(f"decimal precision must be 1..38 and scale <= precision, got {value!r}")
    raise ValueError(
        f"unsupported type {value!r}; use one of {', '.join(SIMPLE_TYPES)} "
        "or decimal(p,s), e.g. decimal(18,2)"
    )


def _check_ident(value: str) -> str:
    if not IDENTIFIER_RE.match(value):
        raise ValueError(f"{value!r} must be snake_case: lowercase letters, digits and _")
    return value


def is_numeric(type_: str) -> bool:
    return type_ in ("int", "bigint", "double") or type_.startswith("decimal(")


DataType = Annotated[str, AfterValidator(_check_type)]
Identifier = Annotated[str, AfterValidator(_check_ident)]


class _Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)


def _duplicates(names: list[str]) -> list[str]:
    seen: set[str] = set()
    return sorted({n for n in names if n in seen or seen.add(n)})


# --- Catalog -------------------------------------------------------------------------


class DataFormat(StrEnum):
    CSV = "csv"
    JSON = "json"  # JSON Lines: one object per line, as Spark reads it by default


class DatasetColumn(_Strict):
    name: Identifier
    type: DataType
    nullable: bool
    pii: bool = False
    description: str = ""


class Dataset(_Strict):
    id: Identifier
    description: str = Field(min_length=1)
    format: DataFormat
    path: str = Field(description="Path relative to the repository root, under data/")
    columns: list[DatasetColumn] = Field(min_length=1)

    @model_validator(mode="after")
    def _check(self) -> Self:
        p = PurePosixPath(self.path)
        if p.is_absolute() or ".." in p.parts or p.parts[:1] != ("data",):
            raise ValueError(f"path {self.path!r} must be relative and inside data/")
        suffix = ".csv" if self.format is DataFormat.CSV else ".json"
        if p.suffix != suffix:
            raise ValueError(f"path {self.path!r} must end in {suffix} for format {self.format}")
        dups = _duplicates([c.name for c in self.columns])
        if dups:
            raise ValueError(f"duplicate column names: {', '.join(dups)}")
        return self

    def column(self, name: str) -> DatasetColumn | None:
        return next((c for c in self.columns if c.name == name), None)

    @property
    def pii_columns(self) -> list[str]:
        return [c.name for c in self.columns if c.pii]


class Catalog(_Strict):
    datasets: list[Dataset] = Field(min_length=1)

    @model_validator(mode="after")
    def _unique_ids(self) -> Self:
        dups = _duplicates([d.id for d in self.datasets])
        if dups:
            raise ValueError(f"duplicate dataset ids: {', '.join(dups)}")
        return self

    def get(self, dataset_id: str) -> Dataset | None:
        return next((d for d in self.datasets if d.id == dataset_id), None)

    @property
    def ids(self) -> list[str]:
        return [d.id for d in self.datasets]


# --- Contracts -----------------------------------------------------------------------


class ContractColumn(_Strict):
    name: Identifier
    type: DataType
    nullable: bool
    unique: bool = False
    min: float | None = None
    max: float | None = None
    references: str | None = Field(
        default=None, description="Referential integrity target as <input>.<column>"
    )

    @model_validator(mode="after")
    def _check(self) -> Self:
        bounded = self.min is not None or self.max is not None
        if bounded and not is_numeric(self.type):
            raise ValueError(f"min/max need a numeric type, not {self.type}")
        if self.min is not None and self.max is not None and self.min > self.max:
            raise ValueError(f"min ({self.min}) is greater than max ({self.max})")
        if self.references is not None and not _REF_RE.match(self.references):
            raise ValueError(
                f"references {self.references!r} must look like <input>.<column>, "
                "e.g. customers.customer_id"
            )
        return self


class Reconciliation(_Strict):
    output: str = Field(description="Aggregate over the output, e.g. sum(revenue_eur)")
    source: str = Field(description="Aggregate over an input, e.g. sum(order_items.net_value_eur)")
    tolerance: float = Field(ge=0)

    @model_validator(mode="after")
    def _check(self) -> Self:
        if not _OUTPUT_EXPR_RE.match(self.output):
            raise ValueError(
                f"output {self.output!r} must be sum(<column>), count(<column>) or count(*)"
            )
        if not _SOURCE_EXPR_RE.match(self.source):
            raise ValueError(
                f"source {self.source!r} must be sum(<input>.<column>), "
                "count(<input>.<column>) or count(<input>.*)"
            )
        if self.output == "sum(*)" or (
            self.source.startswith("sum(") and self.source.endswith(".*)")
        ):
            raise ValueError("sum needs a column, not *")
        return self

    @property
    def output_is_sum(self) -> bool:
        return self.output.startswith("sum(")

    @property
    def source_is_sum(self) -> bool:
        return self.source.startswith("sum(")

    @property
    def output_column(self) -> str | None:
        col = _OUTPUT_EXPR_RE.match(self.output).group(2)  # type: ignore[union-attr]
        return None if col == "*" else col

    @property
    def source_ref(self) -> tuple[str, str | None]:
        m = _SOURCE_EXPR_RE.match(self.source)
        assert m is not None
        return m.group(2), None if m.group(3) == "*" else m.group(3)


class Contract(_Strict):
    name: Identifier = Field(description="Taken from the file name, not from the YAML")
    inputs: list[Identifier] = Field(min_length=1)
    columns: list[ContractColumn] = Field(min_length=1)
    reconciliation: list[Reconciliation] = Field(default_factory=list)
    forbidden_columns: list[Identifier] = Field(default_factory=list)

    @model_validator(mode="after")
    def _check(self) -> Self:
        problems = []
        for label, names in (
            ("inputs", self.inputs),
            ("column names", [c.name for c in self.columns]),
        ):
            dups = _duplicates(names)
            if dups:
                problems.append(f"duplicate {label}: {', '.join(dups)}")
        types = {c.name: c.type for c in self.columns}
        names = set(types)
        clash = sorted(names & set(self.forbidden_columns))
        if clash:
            problems.append(f"forbidden_columns are also output columns: {', '.join(clash)}")
        for c in self.columns:
            if c.references and c.references.split(".")[0] not in self.inputs:
                problems.append(f"column {c.name}: references {c.references!r} is not an input")
        for r in self.reconciliation:
            if r.output_column and r.output_column not in names:
                problems.append(f"reconciliation output {r.output!r}: no such output column")
            elif r.output_is_sum and r.output_column and not is_numeric(types[r.output_column]):
                problems.append(
                    f"reconciliation output {r.output!r}: sum needs a numeric column, "
                    f"{r.output_column} is {types[r.output_column]}"
                )
            if r.source_ref[0] not in self.inputs:
                problems.append(f"reconciliation source {r.source!r}: not one of inputs")
        if problems:
            raise ValueError("; ".join(problems))
        return self
