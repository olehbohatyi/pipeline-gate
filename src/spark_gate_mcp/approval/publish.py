"""Put an approved output in place as a new, complete version of its dataset."""

from __future__ import annotations

import json
import re
import shutil
import tempfile
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from spark_gate_mcp.approval.evidence import hash_directory

_VERSION_RE = re.compile(r"^v(\d+)$")


class OutputChanged(Exception):
    """The copied files are not the approved ones."""


def place_version(
    output: Path, dataset: Path, expected_hash: str, manifest: Mapping[str, Any]
) -> Callable[[int], int]:
    """Return a function that publishes ``output`` under ``dataset`` as the next version.

    It takes the last known version and returns the new one. The files are copied and
    compared with the approved hash before they appear under their final name, so a version
    is always complete and never something that nobody approved.
    """

    def place(last: int) -> int:
        dataset.mkdir(mode=0o700, parents=True, exist_ok=True)
        # A version on disk that the store does not know is a leftover of a crash. Skip it.
        found = [int(m[1]) for p in dataset.iterdir() if (m := _VERSION_RE.match(p.name))]
        version = max(last, *found, 0) + 1
        with tempfile.TemporaryDirectory(prefix=".new-", dir=dataset) as tmp:
            new = Path(tmp) / "version"
            shutil.copytree(output, new / "data", symlinks=True)
            if hash_directory(new / "data") != expected_hash:
                raise OutputChanged
            text = json.dumps({"version": version, **manifest}, indent=2) + "\n"
            (new / "manifest.json").write_text(text, encoding="utf-8")
            new.rename(dataset / f"v{version}")
        return version

    return place
