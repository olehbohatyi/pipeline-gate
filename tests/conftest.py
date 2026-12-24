import os
import pty
import re
import select
import shutil
import subprocess
import time
from collections.abc import Callable, Iterator
from functools import cache
from pathlib import Path

import pytest
from pyspark.sql import SparkSession

from spark_gate_mcp.sandbox import IMAGE

SPARK_JAVA_MAJOR = 17
# Set where Spark tests must run (CI, the Spark image): a missing Java 17 then fails
# the run instead of skipping it.
REQUIRE_SPARK_ENV = "SPARK_GATE_MCP_REQUIRE_SPARK"
STATE_DIR_ENV = "SPARK_GATE_MCP_STATE_DIR"
REQUIRE_SANDBOX_ENV = "SPARK_GATE_MCP_REQUIRE_SANDBOX"


@cache
def java_major() -> int | None:
    """Major version of the JVM Spark would start (JAVA_HOME first, then PATH)."""
    java_home = os.environ.get("JAVA_HOME")
    java = str(Path(java_home, "bin", "java")) if java_home else shutil.which("java")
    if not java:
        return None
    try:
        out = subprocess.run(
            [java, "-version"], capture_output=True, text=True, timeout=30, check=False
        )
    except OSError, subprocess.TimeoutExpired:
        return None
    match = re.search(r'version "(\d+)(?:\.(\d+))?', out.stderr + out.stdout)
    if not match:
        return None
    major = int(match.group(1))
    return int(match.group(2)) if major == 1 and match.group(2) else major


def sandbox_problem() -> str | None:
    """Why sandbox tests cannot run here, or None."""
    try:
        done = subprocess.run(
            ["docker", "image", "inspect", IMAGE], capture_output=True, timeout=30, check=False
        )
    except OSError, subprocess.TimeoutExpired:
        return "Docker is not available"
    if done.returncode:
        return f"Docker is not running or has no image {IMAGE}"
    return None


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    _check_sandbox([item for item in items if item.get_closest_marker("sandbox")])
    _check_spark([item for item in items if item.get_closest_marker("spark")])


def _check_sandbox(sandbox_items: list[pytest.Item]) -> None:
    if not sandbox_items or not (reason := sandbox_problem()):
        return
    if os.environ.get(REQUIRE_SANDBOX_ENV) == "1":
        raise pytest.UsageError(f"{reason}; {REQUIRE_SANDBOX_ENV}=1 forbids skipping sandbox tests")
    for item in sandbox_items:
        item.add_marker(pytest.mark.skip(reason=reason))


def _check_spark(spark_items: list[pytest.Item]) -> None:
    if not spark_items:
        return
    major = java_major()
    if major == SPARK_JAVA_MAJOR:
        return
    found = f"Java {major}" if major else "no Java"
    reason = f"Spark tests need Java {SPARK_JAVA_MAJOR}, found {found} (set JAVA_HOME)"
    if os.environ.get(REQUIRE_SPARK_ENV) == "1":
        raise pytest.UsageError(f"{reason}; {REQUIRE_SPARK_ENV}=1 forbids skipping them")
    for item in spark_items:
        item.add_marker(pytest.mark.skip(reason=reason))


@pytest.fixture(autouse=True)
def state_dir(tmp_path_factory: pytest.TempPathFactory, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Keep run state out of the project folder. Each test starts with none."""
    path = tmp_path_factory.mktemp("state")
    monkeypatch.setenv(STATE_DIR_ENV, str(path))
    return path


@pytest.fixture
def at_terminal() -> Callable[[list[str], str, str], tuple[int, str]]:
    """Run a command in a real terminal; when it shows ``prompt``, type ``answer``."""

    def run(command: list[str], prompt: str, answer: str) -> tuple[int, str]:
        ours, theirs = pty.openpty()
        process = subprocess.Popen(command, stdin=theirs, stdout=theirs, stderr=theirs)
        os.close(theirs)
        screen, typed, deadline = b"", False, time.monotonic() + 300
        try:
            while time.monotonic() < deadline:
                if select.select([ours], [], [], 1)[0]:
                    try:
                        chunk = os.read(ours, 4096)
                    except OSError:  # Linux: the other side is closed
                        chunk = b""
                    if not chunk:
                        break
                    screen += chunk
                elif process.poll() is not None:
                    break
                if not typed and prompt.encode() in screen:
                    os.write(ours, answer.encode() + b"\n")
                    typed = True
            return process.wait(10), screen.decode(errors="replace")
        finally:
            if process.poll() is None:
                process.kill()
                process.wait()
            os.close(ours)

    return run


@pytest.fixture(scope="session")
def spark() -> Iterator[SparkSession]:
    """A small local SparkSession that needs no network: loopback only, no UI."""
    session = (
        SparkSession.builder.master("local[1]")
        .appName("spark-gate-mcp-tests")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()
