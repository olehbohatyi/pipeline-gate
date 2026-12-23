"""Run a pipeline's ``transform`` in a Docker container and collect its output.

The container has no network, no capabilities, a read-only root and no access to the host
beyond read-only inputs and one writable staging directory. The code in it is hostile by
assumption, so whatever it leaves behind is checked before anyone reads it.
"""

from __future__ import annotations

import csv
import io
import json
import os
import shutil
import stat
import subprocess
import tempfile
import threading
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import IO

from spark_gate_mcp.catalog import Dataset

IMAGE = "spark-gate-mcp-sandbox"
LABEL = "spark-gate-mcp.sandbox"
ENTRYPOINT = Path(__file__).with_name("entrypoint.py")
MAX_LOG_BYTES = 64 * 1024
MAX_FILE_BYTES = 1024**3
DOCKER_TIMEOUT_S = 30


class SandboxError(Exception):
    """The sandbox itself failed. Never caused by the agent's code."""


class SandboxStatus(StrEnum):
    OK = "ok"
    FAILED = "failed"
    TIMEOUT = "timeout"
    OUT_OF_MEMORY = "out_of_memory"


@dataclass(frozen=True)
class Limits:
    timeout_s: float = 180
    cpus: int = 2
    memory_mb: int = 2048  # includes files in /tmp
    tmp_mb: int = 512
    pids: int = 512


@dataclass(frozen=True)
class SandboxResult:
    status: SandboxStatus
    log: str  # last output of the container: untrusted, and may contain input data
    duration_s: float
    output: Path | None  # Parquet directory; set only when status is OK


def run_transform(
    code: str,
    inputs: Sequence[Dataset],
    *,
    root: Path,
    staging: Path,
    limits: Limits | None = None,
    image: str = IMAGE,
) -> SandboxResult:
    """Run ``transform`` from ``code`` over the datasets and write Parquet to ``staging``.

    ``root`` is the project root that dataset paths are relative to. ``staging`` must be
    empty or missing, and is emptied again unless the run succeeds.
    """
    limits = limits or Limits()
    if os.getuid() == 0:
        raise SandboxError("refusing to run as root: the container uses the caller's user id")
    staging = staging.resolve()
    staging.mkdir(parents=True, exist_ok=True)
    if any(staging.iterdir()):
        raise SandboxError("the staging directory is not empty")

    with tempfile.TemporaryDirectory(prefix="spark-gate-mcp-") as tmp:
        job = Path(tmp).resolve()
        mounts = [
            _mount(job, "/job"),
            _mount(ENTRYPOINT, "/sandbox/entrypoint.py"),
            # Java needs a name for the user id.
            _mount(job / "passwd", "/etc/passwd"),
            _mount(staging, "/staging", readonly=False),
        ]
        for ds in inputs:
            source = (root / ds.path).resolve()
            if not source.is_file():
                raise SandboxError(f"dataset {ds.id!r}: the data file is missing")
            mounts.append(_mount(source, f"/inputs/{_input_file(ds)}"))
        _write_job(job, code, inputs, limits)

        ok = False
        try:
            result = _run_container(image, mounts, limits, staging)
            ok = result.status is SandboxStatus.OK
            return result
        finally:
            if not ok:
                _empty(staging)


def _input_file(ds: Dataset) -> str:
    return f"{ds.id}.{ds.format.value}"


def _write_job(job: Path, code: str, inputs: Sequence[Dataset], limits: Limits) -> None:
    (job / "pipeline.py").write_text(code, encoding="utf-8")
    (job / "passwd").write_text(
        f"sandbox:x:{os.getuid()}:{os.getgid()}::/tmp:/usr/sbin/nologin\n", encoding="utf-8"
    )
    spec = {
        "cores": limits.cpus,
        "heap_mb": limits.memory_mb // 2,
        "inputs": [
            {
                "id": ds.id,
                "file": _input_file(ds),
                "format": ds.format.value,
                "schema": ", ".join(f"`{c.name}` {c.type}" for c in ds.columns),
            }
            for ds in inputs
        ],
    }
    (job / "job.json").write_text(json.dumps(spec), encoding="utf-8")


def _mount(source: Path, target: str, *, readonly: bool = True) -> str:
    # Docker parses the value as CSV, so a path with a comma or a quote must be quoted.
    fields = ["type=bind", f"source={source}", f"target={target}"]
    if readonly:
        fields.append("readonly")
    out = io.StringIO()
    csv.writer(out, lineterminator="").writerow(fields)
    return out.getvalue()


def _command(name: str, image: str, mounts: Sequence[str], limits: Limits) -> list[str]:
    return [
        *("docker", "run", "--name", name, "--label", LABEL, "--pull", "never", "--init"),
        # Without a network only "localhost" resolves, and Java looks up its own host name.
        *("--network", "none", "--hostname", "localhost"),
        *("--user", f"{os.getuid()}:{os.getgid()}"),
        *("--cap-drop", "ALL", "--security-opt", "no-new-privileges"),
        # Spark unpacks native libraries into /tmp and loads them, hence exec.
        *("--read-only", "--tmpfs", f"/tmp:rw,exec,nosuid,nodev,size={limits.tmp_mb}m"),
        *("--memory", f"{limits.memory_mb}m", "--memory-swap", f"{limits.memory_mb}m"),
        *("--cpus", str(limits.cpus), "--pids-limit", str(limits.pids)),
        *("--ulimit", f"fsize={MAX_FILE_BYTES}", "--log-driver", "none"),
        *("--workdir", "/tmp", "--env", "HOME=/tmp"),
        *(arg for m in mounts for arg in ("--mount", m)),
        *(image, "python", "-I", "-u", "/sandbox/entrypoint.py"),
    ]


def _run_container(
    image: str, mounts: Sequence[str], limits: Limits, staging: Path
) -> SandboxResult:
    name = f"spark-gate-mcp-{uuid.uuid4().hex}"
    started = time.monotonic()
    try:
        proc = subprocess.Popen(
            _command(name, image, mounts, limits),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
        )
    except OSError as e:
        raise SandboxError(f"cannot run docker: {e.strerror or e}") from e
    assert proc.stdout is not None
    tail = _Tail(proc.stdout)
    timed_out = False
    try:
        try:
            proc.wait(limits.timeout_s)
        except subprocess.TimeoutExpired:
            timed_out = True
        state = None if timed_out else _state(name)
    finally:
        _remove(name, proc)
    duration = time.monotonic() - started
    log = tail.text()

    if timed_out:
        return SandboxResult(SandboxStatus.TIMEOUT, log, duration, None)
    if state is None or state["Status"] == "created":  # agent code never ran
        raise SandboxError(f"docker could not start the sandbox: {log.strip()[-500:]}")
    if state["OOMKilled"]:
        return SandboxResult(SandboxStatus.OUT_OF_MEMORY, log, duration, None)
    problem = _output_problem(staging) if state["ExitCode"] == 0 else None
    if state["ExitCode"] != 0 or problem:
        log = f"{log}\n{problem}".strip() if problem else log
        return SandboxResult(SandboxStatus.FAILED, log, duration, None)
    return SandboxResult(SandboxStatus.OK, log, duration, staging / "output")


class _Tail:
    """Drain a stream in the background, keeping only its end."""

    def __init__(self, stream: IO[bytes]) -> None:
        self._stream = stream
        self._data = b""
        self._thread = threading.Thread(target=self._drain, daemon=True)
        self._thread.start()

    def _drain(self) -> None:
        with self._stream:
            while chunk := self._stream.read1(MAX_LOG_BYTES):
                self._data = (self._data + chunk)[-MAX_LOG_BYTES:]

    def text(self) -> str:
        self._thread.join(DOCKER_TIMEOUT_S)
        return self._data.decode("utf-8", errors="replace")


def _docker(*args: str) -> subprocess.CompletedProcess[str]:
    try:
        return subprocess.run(
            ["docker", *args], capture_output=True, text=True, timeout=DOCKER_TIMEOUT_S, check=False
        )
    except (OSError, subprocess.TimeoutExpired) as e:
        raise SandboxError(f"docker {args[0]} failed: {type(e).__name__}") from e


def _state(name: str) -> dict | None:
    done = _docker("inspect", "--type", "container", "--format", "{{json .State}}", name)
    return json.loads(done.stdout) if done.returncode == 0 else None


def _remove(name: str, proc: subprocess.Popen[bytes]) -> None:
    """Kill and remove the container, also when docker is still creating it."""
    deadline = time.monotonic() + DOCKER_TIMEOUT_S
    try:
        while True:
            _docker("rm", "--force", "--volumes", name)
            try:
                proc.wait(1)
                break
            except subprocess.TimeoutExpired:
                if time.monotonic() > deadline:
                    raise SandboxError(f"could not stop container {name}") from None
        # The client may have exited between creating the container and our first attempt.
        _docker("rm", "--force", "--volumes", name)
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait()


def _output_problem(staging: Path) -> str | None:
    """Agent code can write anything here. A link would make the host read its own files."""
    try:
        for folder, dirs, files in os.walk(staging, onerror=_raise):
            for entry in (*dirs, *files):
                path = os.path.join(folder, entry)
                mode = os.lstat(path).st_mode
                if not (stat.S_ISDIR(mode) or stat.S_ISREG(mode)):
                    return "The output contains something other than plain files."
                if not os.access(path, os.R_OK):
                    return "The output contains files that cannot be read."
    except OSError:
        return "The output contains files that cannot be read."
    if not (staging / "output" / "_SUCCESS").is_file():
        return "The run ended without writing an output."
    return None


def _raise(error: OSError) -> None:
    raise error


def _empty(directory: Path) -> None:
    """Delete everything in a directory, also what agent code made inaccessible."""
    try:
        directory.chmod(0o700)
        for folder, dirs, _ in os.walk(directory):  # opens a folder before walking into it
            for name in dirs:
                path = Path(folder, name)
                if not path.is_symlink():
                    path.chmod(0o700)
        for entry in directory.iterdir():
            if entry.is_dir() and not entry.is_symlink():
                shutil.rmtree(entry)
            else:
                entry.unlink()
    except OSError as e:
        raise SandboxError(f"could not empty the staging directory: {e.strerror or e}") from e
