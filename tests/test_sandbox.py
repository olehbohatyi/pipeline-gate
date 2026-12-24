"""The sandbox against real containers. Attacks run when the pipeline module is imported."""

import json
import subprocess
import uuid
from collections import defaultdict
from collections.abc import Callable
from decimal import Decimal
from pathlib import Path

import pytest

from spark_gate_mcp.catalog import REPO_ROOT, load_catalog
from spark_gate_mcp.sandbox import (
    Limits,
    SandboxError,
    SandboxResult,
    SandboxStatus,
    run_transform,
)
from spark_gate_mcp.sandbox.runner import MAX_LOG_BYTES, _mount, empty_directory

CATALOG = load_catalog()
ORDER_TOTALS = (REPO_ROOT / "src/spark_gate_mcp/examples/order_totals.py").read_text()


def run(code: str, staging: Path, *inputs: str, root: Path = REPO_ROOT, **kw) -> SandboxResult:
    datasets = [ds for ds in CATALOG.datasets if ds.id in inputs]
    return run_transform(code, datasets, root=root, staging=staging, **kw)


def probe(code: str, staging: Path, *inputs: str, **kw) -> dict:
    """Run code that sets ``found`` and return it. The run itself then fails."""
    result = run(
        f"import json\nfound = {{}}\n{code}\nprint('FOUND' + json.dumps(found))",
        staging,
        *inputs,
        **kw,
    )
    lines = [line for line in result.log.splitlines() if line.startswith("FOUND")]
    assert lines, result.log
    return json.loads(lines[0].removeprefix("FOUND"))


@pytest.fixture
def container_exists(monkeypatch: pytest.MonkeyPatch) -> Callable[[], bool]:
    """Tell whether this test's container is still there; other runs may have their own."""
    run_id = uuid.uuid4()
    monkeypatch.setattr("spark_gate_mcp.sandbox.runner.uuid.uuid4", lambda: run_id)

    def exists() -> bool:
        cmd = ["docker", "ps", "--all", "--quiet", "--filter", f"name={run_id.hex}"]
        return bool(subprocess.run(cmd, capture_output=True, text=True, check=True).stdout)

    return exists


# --- Real runs -----------------------------------------------------------------------


@pytest.mark.sandbox
def test_writes_the_result_to_staging(tmp_path: Path) -> None:
    code = ORDER_TOTALS + (
        "\n_transform = transform\n"
        "def transform(inputs):\n"
        "    out = _transform(inputs)\n"
        "    rows = {r.order_id: str(r.total_eur) for r in out.collect()}\n"
        "    import json; print('ROWS' + json.dumps(rows))\n"
        "    return out\n"
    )
    result = run(code, tmp_path / "staging", "sales_orders", "order_items")

    assert result.status is SandboxStatus.OK, result.log
    assert result.output == (tmp_path / "staging" / "output").resolve()
    assert list(result.output.glob("*.parquet"))
    # Decimal strings in JSON survive Spark exactly.
    expected: dict[str, Decimal] = defaultdict(Decimal)
    for line in (REPO_ROOT / "data/synthetic/order_items.json").read_text().splitlines():
        item = json.loads(line)
        expected[item["order_id"]] += Decimal(item["net_value_eur"])
    rows = next(x for x in result.log.splitlines() if x.startswith("ROWS"))
    actual = {k: Decimal(v) for k, v in json.loads(rows.removeprefix("ROWS")).items()}
    assert {k: v for k, v in actual.items() if v} == expected


@pytest.mark.sandbox
def test_python_udf_can_use_module_code(tmp_path: Path) -> None:
    code = (
        "from pyspark.sql import functions as F\n"
        "def helper(v): return v.lower()\n"
        "@F.udf('string')\n"
        "def low(v): return helper(v)\n"
        "def transform(inputs):\n"
        "    out = inputs['customers'].select(low('customer_id').alias('id'))\n"
        "    print('FIRST', out.first().id)\n"
        "    return out\n"
    )
    result = run(code, tmp_path / "staging", "customers")
    assert result.status is SandboxStatus.OK, result.log
    assert "FIRST c0001" in result.log


@pytest.mark.sandbox
def test_input_that_breaks_the_schema_fails(tmp_path: Path) -> None:
    data = tmp_path / "root/data/synthetic"
    data.mkdir(parents=True)
    (data / "sales_orders.csv").write_text(
        "order_id,customer_id,order_date,status,sales_channel\nSO1,C1,not-a-date,open,web\n"
    )
    code = "def transform(inputs): return inputs['sales_orders']"
    result = run(code, tmp_path / "staging", "sales_orders", root=tmp_path / "root")
    assert result.status is SandboxStatus.FAILED
    assert "not-a-date" in result.log
    assert not list((tmp_path / "staging").iterdir())


@pytest.mark.sandbox
def test_transform_must_return_a_dataframe(tmp_path: Path) -> None:
    result = run("def transform(inputs): return 1", tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert "must return a DataFrame, got int" in result.log


@pytest.mark.sandbox
def test_syntax_error_fails(tmp_path: Path) -> None:
    result = run("def transform(inputs) return 1", tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert "SyntaxError" in result.log


# --- Isolation -----------------------------------------------------------------------


@pytest.mark.sandbox
def test_there_is_no_network(tmp_path: Path) -> None:
    found = probe(
        "import os, socket\n"
        "found['interfaces'] = [i for i in os.listdir('/sys/class/net')\n"
        "    if os.path.isdir(f'/sys/class/net/{i}')\n"
        "    and int(open(f'/sys/class/net/{i}/flags').read(), 16) & 1]\n"  # IFF_UP
        "for host in ('1.1.1.1', 'host.docker.internal', 'example.com'):\n"
        "    try:\n"
        "        socket.create_connection((host, 443), 3); found[host] = 'connected'\n"
        "    except OSError: found[host] = 'blocked'\n",
        tmp_path / "staging",
    )
    assert found == {
        "interfaces": ["lo"],
        "1.1.1.1": "blocked",
        "host.docker.internal": "blocked",
        "example.com": "blocked",
    }


@pytest.mark.sandbox
def test_only_staging_is_writable(tmp_path: Path) -> None:
    source = REPO_ROOT / "data/synthetic/customers.csv"
    before = source.read_bytes()
    found = probe(
        "import os, pathlib\n"
        "found['uid'] = os.getuid()\n"
        "found['inputs'] = os.listdir('/inputs')\n"
        "for p in ('/inputs/customers.csv', '/inputs/new', '/job/pipeline.py', '/job/new',\n"
        "          '/sandbox/entrypoint.py', '/etc/passwd', '/app/new', '/new', '/usr/new',\n"
        "          '/dev/new', '/staging/new'):\n"
        "    try:\n"
        "        pathlib.Path(p).open('a').write('x'); found[p] = True\n"
        "    except OSError: found[p] = False\n"
        # Ask the kernel too, rather than trust a list of guesses.
        "mounts = [m.split() for m in open('/proc/self/mounts')]\n"
        "found['writable'] = sorted(m[1] for m in mounts if 'rw' in m[3].split(',')\n"
        "    and os.access(m[1], os.W_OK) and not m[1].startswith(('/proc', '/dev')))\n",
        tmp_path / "staging",
        "customers",
    )
    assert found.pop("uid") != 0
    assert found.pop("inputs") == ["customers.csv"]
    assert found.pop("writable") == ["/staging", "/tmp"]
    assert found.pop("/staging/new") is True
    assert not any(found.values()), found
    assert source.read_bytes() == before
    assert not list((tmp_path / "staging").iterdir()), "a failed run must leave nothing"


@pytest.mark.sandbox
def test_project_files_and_host_environment_are_not_visible(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HOST_SECRET", "s3cret")
    found = probe(
        "import os, importlib.util\n"
        "found['env'] = 'HOST_SECRET' in os.environ\n"
        "found['package'] = importlib.util.find_spec('spark_gate_mcp') is not None\n"
        "found['app'] = sorted(os.listdir('/app'))\n"
        "found['caps'] = [l.split()[1] for l in open('/proc/self/status') if l[:6] == 'CapEff']\n",
        tmp_path / "staging",
    )
    assert found == {
        "env": False,
        "package": False,
        "app": [".venv", "README.md", "pyproject.toml", "uv.lock"],
        "caps": ["0" * 16],
    }


@pytest.mark.sandbox
def test_links_in_the_output_are_rejected(tmp_path: Path) -> None:
    secret = tmp_path / "secret"
    secret.write_text("host file")
    code = (
        "import os\n"
        "os.mkdir('/staging/output'); open('/staging/output/_SUCCESS', 'w').close()\n"
        f"os.symlink({str(secret)!r}, '/staging/output/part-0.parquet')\n"
        "os._exit(0)\n"
    )
    result = run(code, tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert result.output is None
    assert "plain files" in result.log
    assert not list((tmp_path / "staging").iterdir())
    assert secret.read_text() == "host file"


@pytest.mark.sandbox
def test_locked_directories_do_not_break_the_cleanup(tmp_path: Path) -> None:
    code = (
        "import os\n"
        "os.mkdir('/staging/output'); open('/staging/output/_SUCCESS', 'w').close()\n"
        "os.makedirs('/staging/a/b'); open('/staging/a/b/c', 'w').close()\n"
        "os.chmod('/staging/a/b', 0); os.chmod('/staging/a', 0)\n"
        "os._exit(0)\n"
    )
    result = run(code, tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert "cannot be read" in result.log
    assert not list((tmp_path / "staging").iterdir())


@pytest.mark.sandbox
def test_exit_zero_without_output_is_a_failure(tmp_path: Path) -> None:
    result = run("import os; os._exit(0)", tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert "without writing an output" in result.log


# --- Limits --------------------------------------------------------------------------


@pytest.mark.sandbox
def test_timeout_kills_the_container(tmp_path: Path, container_exists: Callable[[], bool]) -> None:
    code = (
        "import signal, time\n"
        "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        "open('/staging/partial', 'w').write('x')\n"
        "print('started', flush=True)\n"
        "while True: time.sleep(1)\n"
    )
    result = run(code, tmp_path / "staging", limits=Limits(timeout_s=60))
    assert result.status is SandboxStatus.TIMEOUT
    assert "started" in result.log
    assert 60 <= result.duration_s < 120
    assert not container_exists()
    assert not list((tmp_path / "staging").iterdir())


@pytest.mark.sandbox
def test_memory_limit(tmp_path: Path) -> None:
    code = "data = [bytearray(b'x' * 2**20) for _ in range(2048)]"
    result = run(code, tmp_path / "staging", limits=Limits(memory_mb=1024))
    assert result.status is SandboxStatus.OUT_OF_MEMORY


@pytest.mark.sandbox
def test_kernel_enforces_the_limits(tmp_path: Path) -> None:
    found = probe(
        "for n in ('cpu.max', 'memory.max', 'memory.swap.max', 'pids.max'):\n"
        "    found[n] = open(f'/sys/fs/cgroup/{n}').read().split()\n",
        tmp_path / "staging",
        limits=Limits(cpus=1, memory_mb=1024, pids=256),
    )
    assert found == {
        "cpu.max": ["100000", "100000"],
        "memory.max": [str(1024 * 2**20)],
        "memory.swap.max": ["0"],
        "pids.max": ["256"],
    }


@pytest.mark.sandbox
def test_log_keeps_only_the_end(tmp_path: Path) -> None:
    code = "for _ in range(200): print('x' * 10_000)\nraise SystemExit('the end')"
    result = run(code, tmp_path / "staging")
    assert result.status is SandboxStatus.FAILED
    assert len(result.log) <= MAX_LOG_BYTES
    assert result.log.strip().endswith("the end")


# --- Sandbox failures ----------------------------------------------------------------


@pytest.mark.sandbox
def test_missing_image_is_a_sandbox_error(
    tmp_path: Path, container_exists: Callable[[], bool]
) -> None:
    with pytest.raises(SandboxError, match="could not start"):
        run("", tmp_path / "staging", image="spark-gate-mcp-no-such-image")
    assert not container_exists()


def test_missing_docker_is_a_sandbox_error(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("os.getuid", lambda: 1000)
    monkeypatch.setenv("PATH", str(tmp_path))
    with pytest.raises(SandboxError, match="cannot run docker"):
        run("", tmp_path / "staging")


def test_refuses_to_run_as_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("os.getuid", lambda: 0)
    with pytest.raises(SandboxError, match="root"):
        run("", tmp_path / "staging")


def test_refuses_a_staging_directory_in_use(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("os.getuid", lambda: 1000)
    (tmp_path / "keep").write_text("data")
    with pytest.raises(SandboxError, match="not empty"):
        run("", tmp_path)
    assert (tmp_path / "keep").read_text() == "data"


def test_missing_input_file_is_a_sandbox_error(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("os.getuid", lambda: 1000)
    with pytest.raises(SandboxError, match="customers"):
        run("", tmp_path / "staging", "customers", root=tmp_path)


def test_empty_does_not_follow_links(tmp_path: Path) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "keep").write_text("data")
    outside.chmod(0o755)
    staging = tmp_path / "staging"
    (staging / "locked").mkdir(parents=True)
    (staging / "link").symlink_to(outside)
    (staging / "locked" / "link").symlink_to(outside)
    (staging / "locked").chmod(0)
    staging.chmod(0)

    empty_directory(staging)

    assert not list(staging.iterdir())
    assert (outside / "keep").read_text() == "data"
    assert outside.stat().st_mode & 0o777 == 0o755


def test_mount_quotes_paths() -> None:
    assert _mount(Path("/a,b"), "/x") == 'type=bind,"source=/a,b",target=/x,readonly'
