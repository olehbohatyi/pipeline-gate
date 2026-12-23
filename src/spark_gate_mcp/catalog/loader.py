"""Load the dataset catalog and output contracts from YAML.

Every failure raises :class:`CatalogError` with the file path, the field and the reason,
whether the YAML is malformed or well-formed but violates the schema.
"""

from __future__ import annotations

from collections.abc import Hashable
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, ValidationError

from spark_gate_mcp.catalog.models import IDENTIFIER_RE, Catalog, Contract, is_numeric

REPO_ROOT = Path(__file__).resolve().parents[3]
CATALOG_PATH = REPO_ROOT / "catalog" / "datasets.yaml"
CONTRACTS_DIR = REPO_ROOT / "contracts"


@dataclass(frozen=True)
class Issue:
    field: str  # dotted location such as "columns[1].type"; "" for the whole file
    reason: str

    def __str__(self) -> str:
        return f"{self.field}: {self.reason}" if self.field else self.reason


class CatalogError(Exception):
    """A catalog or contract file is unreadable, malformed or invalid."""

    def __init__(self, path: Path, issues: list[Issue]) -> None:
        self.path = path
        self.issues = issues
        lines = "\n".join(f"  - {i}" for i in issues)
        super().__init__(f"invalid {path}:\n{lines}")


class _UniqueKeyLoader(yaml.SafeLoader):
    """SafeLoader that rejects duplicate mapping keys instead of keeping the last one."""


def _construct_mapping(loader: yaml.SafeLoader, node: yaml.MappingNode) -> dict[Any, Any]:
    seen: set[Hashable] = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node)
        try:
            duplicate = key in seen
        except TypeError:  # a list or mapping used as a key
            raise yaml.constructor.ConstructorError(
                None, None, "found unhashable key", key_node.start_mark
            ) from None
        if duplicate:
            raise yaml.constructor.ConstructorError(
                None, None, f"duplicate key {key!r}", key_node.start_mark
            )
        seen.add(key)
    return loader.construct_mapping(node)


_UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _construct_mapping)


def _read_yaml(path: Path) -> dict[str, Any]:
    try:
        text = path.read_text(encoding="utf-8")
    except OSError as e:
        raise CatalogError(path, [Issue("", f"cannot read file: {e.strerror or e}")]) from e
    except UnicodeDecodeError as e:
        raise CatalogError(
            path, [Issue("", f"file is not valid UTF-8 (byte offset {e.start})")]
        ) from e
    try:
        data = yaml.load(text, Loader=_UniqueKeyLoader)  # SafeLoader subclass: no arbitrary objects
    except yaml.YAMLError as e:
        mark = getattr(e, "problem_mark", None)
        where = f"line {mark.line + 1}, column {mark.column + 1}: " if mark else ""
        problem = getattr(e, "problem", None) or str(e)
        raise CatalogError(path, [Issue("", f"YAML syntax error at {where}{problem}")]) from e
    if data is None:
        raise CatalogError(path, [Issue("", "file is empty")])
    if not isinstance(data, dict):
        raise CatalogError(
            path, [Issue("", f"top level must be a mapping, got {type(data).__name__}")]
        )
    return data


def _loc(loc: tuple[int | str, ...]) -> str:
    out = ""
    for part in loc:
        out += f"[{part}]" if isinstance(part, int) else (f".{part}" if out else str(part))
    return out


def _validate[M: BaseModel](model: type[M], data: dict[str, Any], path: Path) -> M:
    try:
        return model.model_validate(data)
    except ValidationError as e:
        issues = []
        for err in e.errors():
            reason = err["msg"].removeprefix("Value error, ")
            if err["type"] == "extra_forbidden":
                reason = "unknown field"
            issues.append(Issue(_loc(err["loc"]), reason))
        raise CatalogError(path, issues) from e


def load_catalog(path: Path = CATALOG_PATH) -> Catalog:
    """Read and validate the dataset catalog."""
    return _validate(Catalog, _read_yaml(path), path)


def load_contract(path: Path, catalog: Catalog | None = None) -> Contract:
    """Read and validate one contract; its name is the file stem.

    With a catalog, also check that inputs and every ``<input>.<column>`` reference exist.
    """
    if not IDENTIFIER_RE.match(path.stem):
        raise CatalogError(
            path,
            [Issue("", f"file name must be snake_case, e.g. order_totals.yaml; got {path.name!r}")],
        )
    data = _read_yaml(path)
    if "name" in data:
        raise CatalogError(path, [Issue("name", "unknown field; the file name is the name")])
    contract = _validate(Contract, {"name": path.stem, **data}, path)
    if catalog is not None:
        issues = _check_against_catalog(contract, catalog)
        if issues:
            raise CatalogError(path, issues)
    return contract


def load_contracts(
    directory: Path = CONTRACTS_DIR, catalog: Catalog | None = None
) -> dict[str, Contract]:
    """Load every ``*.yaml`` contract in a directory, keyed by name.

    A ``*.yml`` file is an error rather than silently skipped.
    """
    stray = sorted(directory.glob("*.yml"))
    if stray:
        raise CatalogError(stray[0], [Issue("", "contracts must use the .yaml extension")])
    return {p.stem: load_contract(p, catalog) for p in sorted(directory.glob("*.yaml"))}


def _check_against_catalog(contract: Contract, catalog: Catalog) -> list[Issue]:
    issues = []
    for i, name in enumerate(contract.inputs):
        if catalog.get(name) is None:
            issues.append(
                Issue(f"inputs[{i}]", f"unknown dataset {name!r}; known: {', '.join(catalog.ids)}")
            )

    def check_ref(field: str, dataset_id: str, column: str | None, numeric: bool = False) -> None:
        ds = catalog.get(dataset_id)
        if ds is None or column is None:
            return
        col = ds.column(column)
        if col is None:
            issues.append(Issue(field, f"dataset {dataset_id!r} has no column {column!r}"))
        elif numeric and not is_numeric(col.type):
            issues.append(
                Issue(field, f"sum needs a numeric column; {dataset_id}.{column} is {col.type}")
            )

    for i, col in enumerate(contract.columns):
        if col.references:
            ds_id, ref_col = col.references.split(".")
            check_ref(f"columns[{i}].references", ds_id, ref_col)
    for i, rec in enumerate(contract.reconciliation):
        check_ref(f"reconciliation[{i}].source", *rec.source_ref, numeric=rec.source_is_sum)
    return issues
