"""Run a pipeline, its tests or a check of its output in a Docker container.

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
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from enum import StrEnum
from pathlib import Path
from typing import IO, Any

from pydantic import BaseModel, Field, ValidationError

from spark_gate_mcp.catalog import Contract, Dataset

IMAGE = "spark-gate-mcp-sandbox"
LABEL = "spark-gate-mcp.sandbox"
ENTRYPOINT = Path(__file__).with_name("entrypoint.py")
MAX_LOG_BYTES = 64 * 1024
MAX_FILE_BYTES = 1024**3
MAX_REPORT_BYTES = 1024**2
DOCKER_TIMEOUT_S = 30
SAMPLE_ROWS = 5
# If the server dies, nobody removes the container; it then stops by itself this much later.
ORPHAN_GRACE_S = 60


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


class CodeError(BaseModel):
    """An exception from agent code. Untrusted, and ``text`` may contain input data."""

    type: str
    condition: str | None = None  # Spark's name for the error, e.g. DIVIDE_BY_ZERO
    text: str = ""
    file: str | None = None
    line: int | None = None


class TestFailure(BaseModel):
    __test__ = False  # not a test class for pytest

    test: str
    error: CodeError


class TestReport(BaseModel):
    """What pytest reported. It shares a process with agent code, so it proves nothing."""

    __test__ = False

    passed: int = Field(ge=0)
    failed: int = Field(ge=0)
    skipped: int = Field(ge=0)
    failures: list[TestFailure]


class ColumnProfile(BaseModel):
    name: str
    type: str
    nulls: int
    distinct: int


class OutputProfile(BaseModel):
    """Statistics and first rows of an output. Names and values may contain input data."""

    row_count: int
    column_count: int
    columns: list[ColumnProfile]  # the first ones, if there are very many
    rows: list[list[str | None]]


class ColumnFacts(BaseModel):
    nulls: int
    repeated: int  # how many values are left over when each is counted once
    out_of_range: int
    orphans: int  # values that the referenced column does not have


class OutputFacts(BaseModel):
    """An output measured against its contract. Only column names come from the output."""

    types: dict[str, str | None]  # contract column -> its type in the output, None if missing
    unexpected: list[str]  # the first ones, if there are very many
    unexpected_count: int
    forbidden: list[str]
    columns: dict[str, ColumnFacts] = {}  # only columns with the right type
    totals: list[tuple[str | None, str | None] | None] = []  # output and source, per rule
    pii: list[tuple[str, str]] = []  # output column, <input>.<column> whose values it has
    errors: dict[str, CodeError] = {}  # gate -> why it could not be measured


@dataclass(frozen=True)
class SandboxResult:
    status: SandboxStatus
    log: str  # last output of the container: untrusted, and may contain input data
    duration_s: float
    output: Path | None = None  # Parquet directory of a successful transform
    error: CodeError | None = None  # set when the code raised an exception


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
    staging = staging.resolve()
    staging.mkdir(parents=True, exist_ok=True)
    if any(staging.iterdir()):
        raise SandboxError("the staging directory is not empty")
    mounts, spec = _input_mounts(inputs, root), _input_spec(inputs)
    ok = False
    try:
        result = _run_job(
            {"mode": "transform", "inputs": spec},
            {"pipeline.py": code},
            mounts,
            staging=staging,
            expected="output/_SUCCESS",
            limits=limits,
            image=image,
        )
        ok = result.status is SandboxStatus.OK
        return replace(result, output=staging / "output") if ok else result
    finally:
        if not ok:
            empty_directory(staging)


def run_tests(
    code: str, tests: str, *, limits: Limits | None = None, image: str = IMAGE
) -> tuple[SandboxResult, TestReport | None]:
    """Run the agent's pytest module against its pipeline. No dataset is mounted.

    Failing tests are a successful run: the report, set only when status is OK, lists them.
    """
    files = {"pipeline.py": code, "test_pipeline.py": tests}
    return _run_report(TestReport, {"mode": "tests"}, files, [], limits, image)


def profile_output(
    output: Path, *, rows: int = SAMPLE_ROWS, limits: Limits | None = None, image: str = IMAGE
) -> tuple[SandboxResult, OutputProfile | None]:
    """Read a transform's output in a fresh container, without any agent code in it.

    ``rows`` is how many rows to return. Everything together must fit into a report.
    """
    mounts = [_mount(output.resolve(), "/output")]
    return _run_report(OutputProfile, {"mode": "profile", "rows": rows}, {}, mounts, limits, image)


def measure_output(
    output: Path,
    contract: Contract,
    inputs: Sequence[Dataset],
    *,
    root: Path,
    limits: Limits | None = None,
    image: str = IMAGE,
) -> tuple[SandboxResult, OutputFacts | None]:
    """Compare an output with its contract and inputs, without any agent code around."""
    spec = {
        "mode": "measure",
        "inputs": _input_spec(inputs),
        "contract": contract.model_dump(mode="json"),
        "pii": {ds.id: ds.pii_columns for ds in inputs},
    }
    mounts = [_mount(output.resolve(), "/output"), *_input_mounts(inputs, root)]
    return _run_report(OutputFacts, spec, {}, mounts, limits, image)


def _run_report[M: BaseModel](
    model: type[M],
    spec: dict[str, Any],
    files: Mapping[str, str],
    mounts: Sequence[str],
    limits: Limits | None,
    image: str,
) -> tuple[SandboxResult, M | None]:
    with tempfile.TemporaryDirectory(prefix="spark-gate-mcp-") as tmp:
        staging = Path(tmp).resolve()
        try:
            result = _run_job(
                spec,
                files,
                mounts,
                staging=staging,
                expected="report.json",
                limits=limits,
                image=image,
            )
            if result.status is not SandboxStatus.OK:
                return result, None
            report = _read_json(staging / "report.json", model)
        finally:
            empty_directory(staging)
    if report is None:
        log = f"{result.log}\nThe run left no valid report.".strip()
        return replace(result, status=SandboxStatus.FAILED, log=log), None
    return result, report


def _run_job(
    spec: dict[str, Any],
    files: Mapping[str, str],
    mounts: Sequence[str],
    *,
    staging: Path,
    expected: str,
    limits: Limits | None,
    image: str,
) -> SandboxResult:
    """Run the entrypoint once. ``expected`` is the file a successful run leaves in staging."""
    limits = limits or Limits()
    if os.getuid() == 0:
        raise SandboxError("refusing to run as root: the container uses the caller's user id")
    spec = {"cores": limits.cpus, "heap_mb": limits.memory_mb // 2, **spec}
    passwd = f"sandbox:x:{os.getuid()}:{os.getgid()}::/tmp:/usr/sbin/nologin\n"
    with tempfile.TemporaryDirectory(prefix="spark-gate-mcp-") as tmp:
        job = Path(tmp).resolve()
        for name, text in {**files, "passwd": passwd, "job.json": json.dumps(spec)}.items():
            (job / name).write_text(text, encoding="utf-8")
        all_mounts = [
            _mount(job, "/job"),
            _mount(ENTRYPOINT, "/sandbox/entrypoint.py"),
            # Java needs a name for the user id.
            _mount(job / "passwd", "/etc/passwd"),
            _mount(staging, "/staging", readonly=False),
            *mounts,
        ]
        return _run_container(image, all_mounts, limits, staging, expected)


def _input_mounts(inputs: Sequence[Dataset], root: Path) -> list[str]:
    mounts = []
    for ds in inputs:
        source = (root / ds.path).resolve()
        if not source.is_file():
            raise SandboxError(f"dataset {ds.id!r}: the data file is missing")
        mounts.append(_mount(source, f"/inputs/{_input_file(ds)}"))
    return mounts


def _input_spec(inputs: Sequence[Dataset]) -> list[dict[str, str]]:
    return [
        {
            "id": ds.id,
            "file": _input_file(ds),
            "format": ds.format.value,
            "schema": ", ".join(f"`{c.name}` {c.type}" for c in ds.columns),
        }
        for ds in inputs
    ]


def _input_file(ds: Dataset) -> str:
    return f"{ds.id}.{ds.format.value}"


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
        *(image, "timeout", "--signal=KILL", str(limits.timeout_s + ORPHAN_GRACE_S)),
        *("python", "-I", "-u", "/sandbox/entrypoint.py"),
    ]


def _run_container(
    image: str, mounts: Sequence[str], limits: Limits, staging: Path, expected: str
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
        return SandboxResult(SandboxStatus.TIMEOUT, log, duration)
    if state is None or state["Status"] == "created":  # agent code never ran
        raise SandboxError(f"docker could not start the sandbox: {log.strip()[-500:]}")
    if state["OOMKilled"]:
        return SandboxResult(SandboxStatus.OUT_OF_MEMORY, log, duration)
    problem = _output_problem(staging, expected) if state["ExitCode"] == 0 else None
    if state["ExitCode"] != 0 or problem:
        log = f"{log}\n{problem}".strip() if problem else log
        error = _read_json(staging / "error.json", CodeError)
        return SandboxResult(SandboxStatus.FAILED, log, duration, error=error)
    return SandboxResult(SandboxStatus.OK, log, duration)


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


def _output_problem(staging: Path, expected: str) -> str | None:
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
    if not (staging / expected).is_file():
        return "The run ended without writing an output."
    return None


def _read_json[M: BaseModel](path: Path, model: type[M]) -> M | None:
    """Read a file agent code may have written: no links, no pipes, limited size."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with open(fd, "rb") as f:
            if not stat.S_ISREG(os.fstat(fd).st_mode):
                return None
            data = f.read(MAX_REPORT_BYTES + 1)
        return model.model_validate_json(data) if len(data) <= MAX_REPORT_BYTES else None
    except OSError, ValidationError:
        return None


def _raise(error: OSError) -> None:
    raise error


def empty_directory(directory: Path) -> None:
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
