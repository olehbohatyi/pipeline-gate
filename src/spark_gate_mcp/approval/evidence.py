"""What an approval is bound to: SHA-256 of the code, contract, inputs and output.

The output is included because it is what gets published: without its hash, a file swapped in
staging after the review would pass.
"""

from __future__ import annotations

import hashlib
import os
from collections.abc import Mapping, Sequence
from pathlib import Path

from spark_gate_mcp.catalog import Dataset

type Evidence = dict[str, str]


def collect_evidence(
    code: str, contract: Path, inputs: Sequence[Dataset], root: Path, output: Path | None = None
) -> Evidence:
    """Hash everything a result depends on. Raises OSError if a file cannot be read."""
    evidence = {"code": hashlib.sha256(code.encode()).hexdigest(), "contract": _file(contract)}
    for ds in inputs:
        # The catalog entry decides how the file is read and what counts as PII.
        entry = ds.model_dump_json()
        evidence[f"input {ds.id}"] = _text(f"{entry}\n{_file(root / ds.path)}")
    if output is not None:
        evidence["output"] = hash_directory(output)
    return evidence


def changes(before: Mapping[str, str], after: Mapping[str, str]) -> list[str]:
    """Name what differs between two collections of hashes."""
    return sorted(k for k in before.keys() | after.keys() if before.get(k) != after.get(k))


def hash_directory(directory: Path) -> str:
    """Hash the names and contents of all files. Links are refused, not followed."""
    lines = []
    for folder, dirs, files in os.walk(directory, onerror=_raise):
        for name in (*dirs, *files):
            path = Path(folder, name)
            if path.is_symlink():
                raise OSError(f"{name} is a link")
            if name in files:
                lines.append(f"{path.relative_to(directory).as_posix()}\0{_file(path)}")
    return _text("\n".join(sorted(lines)))


def _text(text: str) -> str:
    return hashlib.sha256(text.encode()).hexdigest()


def _file(path: Path) -> str:
    with path.open("rb") as f:
        return hashlib.file_digest(f, "sha256").hexdigest()


def _raise(error: OSError) -> None:
    raise error
