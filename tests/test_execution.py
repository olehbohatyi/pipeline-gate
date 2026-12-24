"""run_tests and run_pipeline through the MCP server."""

import json
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client

from spark_gate_mcp.approval import collect_evidence
from spark_gate_mcp.catalog import REPO_ROOT, load_catalog
from spark_gate_mcp.catalog.sample import MIN_PARTIAL_CHARS, PII_MASK, PiiMask
from spark_gate_mcp.runs import RunStatus, RunStore
from spark_gate_mcp.sandbox import (
    CodeError,
    ColumnProfile,
    Limits,
    OutputProfile,
    SandboxError,
    SandboxResult,
    SandboxStatus,
    TestReport,
)
from spark_gate_mcp.sandbox.explain import MAX_MESSAGE_CHARS, explain, explain_error
from spark_gate_mcp.sandbox.runner import MAX_REPORT_BYTES, _read_json
from spark_gate_mcp.server import build_server

ORDER_TOTALS = (REPO_ROOT / "src/spark_gate_mcp/examples/order_totals.py").read_text()
EMAIL = "customer001@example.com"
PHONE = "+1-555-0101"
IMPORTS = "from pyspark.sql import functions as F\n"
CUSTOMERS = load_catalog().get("customers")
TESTS = """
from datetime import date
from decimal import Decimal

import pytest

from pipeline import transform


@pytest.fixture
def out(spark):
    orders = spark.createDataFrame(
        [("SO1", "C1", date(2026, 1, 5))], "order_id string, customer_id string, order_date date"
    )
    items = spark.createDataFrame(
        [("SO1", Decimal("1.50")), ("SO1", Decimal("2.00"))],
        "order_id string, net_value_eur decimal(18,2)",
    )
    return transform({"sales_orders": orders, "order_items": items})


def test_total(out):
    assert out.first().total_eur == Decimal("3.50")
"""

type Call = Callable[..., dict[str, Any]]


@pytest.fixture
def call() -> Call:
    server = build_server()

    def call(tool: str, **arguments: Any) -> dict[str, Any]:
        async def main() -> dict[str, Any]:
            async with Client(server) as client:
                result = await client.call_tool(tool, arguments)
                return json.loads(result.content[0].text)

        return anyio.run(main)

    return call


@pytest.fixture
def ready(call: Call, state_dir: Path) -> Callable[..., str]:
    """Save a pipeline and mark its gates as passed, so that a test needs fewer containers."""

    def ready(code: str, name: str = "customer_revenue", gates: tuple = ("G1", "G2")) -> str:
        saved = call("save_pipeline", name=name, code=code, tests=TESTS)
        for gate, status in zip(gates, (RunStatus.VALIDATED, RunStatus.TESTED), strict=False):
            RunStore(state_dir).record_gate(
                saved["run_id"], saved["attempt"], gate, issues=[], passed_status=status
            )
        return saved["run_id"]

    return ready


def staged(state_dir: Path, run_id: str) -> list[Path]:
    """What the attempts of a run left in staging. An empty attempt directory may remain."""
    return list((state_dir / "staging" / run_id).glob("*/*"))


# --- Real runs -----------------------------------------------------------------------


@pytest.mark.sandbox
def test_from_code_to_a_published_version(
    call: Call, state_dir: Path, at_terminal: Callable[..., tuple[int, str]]
) -> None:
    run_id = call("save_pipeline", name="order_totals", code=ORDER_TOTALS, tests=TESTS)["run_id"]
    assert call("validate_pipeline", run_id=run_id)["status"] == "validated"

    tested = call("run_tests", run_id=run_id)
    assert (tested["status"], tested["issues"]) == ("tested", [])
    assert (tested["passed"], tested["failed"], tested["skipped"]) == (1, 0, 0)

    out = call("run_pipeline", run_id=run_id)
    assert out["status"] == "executed"
    orders = (REPO_ROOT / "data/synthetic/sales_orders.csv").read_text().splitlines()[1:]
    assert out["statistics"]["row_count"] == len(orders)
    columns = {c.pop("name"): c for c in out["statistics"]["columns"]}
    assert columns["order_id"] == {"type": "string", "nulls": 0, "distinct": len(orders)}
    assert columns["total_eur"]["type"] == "decimal(18,2)"
    assert "Untrusted data" in out["sample"]["notice"]
    assert len(out["sample"]["rows"]) == 5
    known = {tuple(line.split(",")[:3]) for line in orders}
    for row in out["sample"]["rows"]:
        assert (row["order_id"], row["customer_id"], row["order_date"]) in known

    [output] = staged(state_dir, run_id)
    assert output == state_dir / "staging" / run_id / "1" / "output"
    assert list(output.glob("*.parquet"))
    checked = call("check_quality", run_id=run_id)
    assert checked["status"] == "checked"
    assert checked["gates"] == [
        {"gate": g, "passed": True, "issues": []} for g in ("G3", "G4", "G5", "G6")
    ]

    # The real command in a real terminal.
    assert call("request_approval", run_id=run_id)["status"] == "pending_approval"
    code, screen = at_terminal(
        [sys.executable, "-m", "spark_gate_mcp.cli", "approve", run_id],
        "Type order_totals to approve",
        "order_totals",
    )
    assert code == 0, screen
    assert "def transform" in screen
    assert f"{len(orders)} rows" in screen
    published = call("publish_pipeline", run_id=run_id)
    assert (published["status"], published["version"]) == ("published", 1)
    data = state_dir / "published/order_totals/v1/data"
    assert {p.name for p in data.iterdir()} == {p.name for p in output.iterdir()}

    [history] = call("get_run", run_id=run_id)["history"]
    assert [(g["gate"], g["passed"]) for g in history["gates"]] == [
        ("G1", True),
        ("G2", True),
        ("run", True),
        *((g, True) for g in ("G3", "G4", "G5", "G6")),
    ]


@pytest.mark.sandbox
def test_failing_tests_are_reported(call: Call) -> None:
    tests = (
        TESTS
        + "\n\ndef test_count(out):\n    assert out.count() == 7\n"
        + "\n\ndef test_column(out):\n    out.select('nope')\n"
        + "\n\ndef test_cast(spark):\n    spark.sql(\"select cast('x' as int)\").collect()\n"
        + "\n\n@pytest.mark.xfail\ndef test_known():\n    assert False\n"
        + "\n\n@pytest.mark.xfail(strict=True)\ndef test_strict():\n    pass\n"
    )
    saved = call("save_pipeline", name="order_totals", code=ORDER_TOTALS, tests=tests)
    call("validate_pipeline", run_id=saved["run_id"])
    out = call("run_tests", run_id=saved["run_id"])
    assert out["status"] == "rejected"
    assert (out["passed"], out["failed"], out["skipped"]) == (1, 4, 1)
    issues = {i["test"]: i for i in out["issues"]}
    assert set(issues) == {"test_count", "test_column", "test_cast", "test_strict"}
    assert "assert 1 == 7" in issues["test_count"]["message"]
    assert "UNRESOLVED_COLUMN" in issues["test_column"]["message"]
    assert "test_pipeline.py line" in issues["test_column"]["message"]
    assert "describe_dataset" in issues["test_column"]["hint"]
    assert "The value 'x'" in issues["test_cast"]["message"]  # only fixtures: shown in full
    assert "Aggregate [" not in str(out)
    assert "SQLSTATE" not in str(out)


@pytest.mark.sandbox
def test_tests_that_cannot_be_imported(call: Call) -> None:
    tests = "from pipeline import transfrom\n\n\ndef test_it():\n    assert transfrom\n"
    saved = call("save_pipeline", name="order_totals", code=ORDER_TOTALS, tests=tests)
    call("validate_pipeline", run_id=saved["run_id"])
    out = call("run_tests", run_id=saved["run_id"])
    assert out["status"] == "rejected"
    [issue] = out["issues"]
    assert "cannot import name 'transfrom'" in issue["message"]


@pytest.mark.sandbox
@pytest.mark.parametrize(
    ("code", "kind", "line"),
    [
        (
            "def transform(inputs):\n"
            "    return inputs['customers'].select(F.col('email').cast('int').alias('n'))\n",
            "CAST_INVALID_INPUT",
            3,
        ),
        (
            "@F.udf('double')\n"
            "def number(v):\n"
            "    return float(v)\n"
            "def transform(inputs):\n"
            "    return inputs['customers'].select(number('email').alias('n'))\n",
            "ValueError",
            4,
        ),
    ],
)
def test_runtime_errors_do_not_quote_data(
    call: Call, ready: Callable[..., str], state_dir: Path, code: str, kind: str, line: int
) -> None:
    run_id = ready(IMPORTS + code)
    out = call("run_pipeline", run_id=run_id)
    assert out["code"] == "pipeline_failed"
    assert out["message"].startswith(f"{kind} (pipeline.py line {line}): The text is withheld")
    assert out["hint"]
    run = call("get_run", run_id=run_id)
    assert run["status"] == "rejected"
    assert run["history"][0]["gates"][-1]["issues"] == [
        {"message": out["message"], "hint": out["hint"]}
    ]
    assert "example.com" not in json.dumps([out, run])
    assert staged(state_dir, run_id) == []


@pytest.mark.sandbox
def test_pii_is_masked_wherever_it_appears_in_the_output(
    call: Call, ready: Callable[..., str]
) -> None:
    code = IMPORTS + (
        "def transform(inputs):\n"
        "    c = inputs['customers'].orderBy('customer_id').limit(1)\n"
        "    names = c.groupBy('customer_id', 'phone').pivot('email').count()\n"
        "    return names.select('*', F.concat(F.lit('to '), F.upper(F.lit("
        f"'{EMAIL}'))).alias('note'), F.lit('x').alias('email'))\n"
    )
    out = call("run_pipeline", run_id=ready(code))
    [row] = out["sample"]["rows"]
    assert row == {
        "customer_id": "C0001",
        "phone": PII_MASK,
        PII_MASK: "1",
        "note": f"to {PII_MASK}",
        "email": PII_MASK,
    }
    assert [c["name"] for c in out["statistics"]["columns"]] == list(row)


@pytest.mark.sandbox
def test_wrong_output_is_rejected_by_every_gate(
    call: Call, ready: Callable[..., str], state_dir: Path
) -> None:
    code = IMPORTS + (
        "def transform(inputs):\n"
        "    return inputs['customers'].select(\n"
        "        F.concat('customer_id', F.lit('/'), 'email').alias('customer_id'),\n"
        "        F.lit(1).cast('decimal(18,2)').alias('revenue_eur'),\n"
        "        'phone',\n"
        "    )\n"
    )
    run_id = ready(code)
    call("run_pipeline", run_id=run_id)
    out = call("check_quality", run_id=run_id)
    assert out["status"] == "rejected"
    gates = {g["gate"]: g for g in out["gates"]}
    assert {g for g in gates if gates[g]["passed"]} == {"G4"}
    assert "phone" in gates["G3"]["issues"][0]["message"]
    assert "sum(revenue_eur) is 40.00" in gates["G5"]["issues"][0]["message"]
    messages = [i["message"] for i in gates["G6"]["issues"]]
    assert messages == [
        "Column phone is forbidden by the contract.",
        "Column customer_id contains values of customers.email.",
        "Column phone contains values of customers.phone.",
    ]
    assert "example.com" not in json.dumps(out)
    assert not RunStore(state_dir).get(run_id).current.output_passed


# --- Without a sandbox ---------------------------------------------------------------


def fake_sandbox(
    monkeypatch: pytest.MonkeyPatch, result: SandboxResult | Exception, profile: Any = None
) -> None:
    def transform(*_: Any, staging: Path, **__: Any) -> SandboxResult:
        if isinstance(result, Exception):
            raise result
        if result.output:
            (staging / "output").mkdir(parents=True)
        return result

    monkeypatch.setattr("spark_gate_mcp.server.app.run_transform", transform)
    monkeypatch.setattr("spark_gate_mcp.server.app.profile_output", lambda *_, **__: profile)


def test_steps_have_an_order(call: Call, ready: Callable[..., str]) -> None:
    run_id = ready(ORDER_TOTALS, gates=())
    for tool in ("run_tests", "run_pipeline"):
        body = call(tool, run_id=run_id)
        assert body["code"] == "step_required"
        assert "validate_pipeline" in body["hint"]
    run_id = ready(ORDER_TOTALS, gates=("G1",))
    body = call("run_pipeline", run_id=run_id)
    assert body["code"] == "step_required"
    assert "run_tests" in body["hint"]
    # Results belong to a version: a new one starts over.
    ready(ORDER_TOTALS)
    assert ready(ORDER_TOTALS, gates=()) == run_id
    assert call("run_pipeline", run_id=run_id)["code"] == "step_required"


def test_check_quality_needs_an_output(
    call: Call, ready: Callable[..., str], state_dir: Path
) -> None:
    run_id = ready(ORDER_TOTALS)
    body = call("check_quality", run_id=run_id)
    assert (body["code"], "run_pipeline" in body["hint"]) == ("step_required", True)
    RunStore(state_dir).record_gate(run_id, 1, "run", issues=[], passed_status=RunStatus.EXECUTED)
    body = call("check_quality", run_id=run_id)
    assert body["code"] == "output_stale"
    assert "no longer in staging" in body["message"]


def test_a_check_that_cannot_finish_decides_nothing(
    call: Call, ready: Callable[..., str], monkeypatch: pytest.MonkeyPatch, state_dir: Path
) -> None:
    run_id = ready(ORDER_TOTALS)
    output = state_dir / "staging" / run_id / "1" / "output"
    output.mkdir(parents=True)
    catalog = load_catalog()
    evidence = collect_evidence(
        ORDER_TOTALS,
        REPO_ROOT / "contracts/customer_revenue.yaml",
        [d for n in ("sales_orders", "order_items", "customers") if (d := catalog.get(n))],
        REPO_ROOT,
        output,
    )
    RunStore(state_dir).record_gate(
        run_id, 1, "run", issues=[], passed_status=RunStatus.EXECUTED, evidence=evidence
    )
    timeout = SandboxResult(SandboxStatus.TIMEOUT, "", 180)
    monkeypatch.setattr(
        "spark_gate_mcp.server.app.measure_output", lambda *_, **__: (timeout, None)
    )
    assert call("check_quality", run_id=run_id)["code"] == "check_failed"
    assert call("get_run", run_id=run_id)["status"] == "executed"
    assert not RunStore(state_dir).get(run_id).current.output_passed


def test_a_new_output_needs_new_checks(ready: Callable[..., str], state_dir: Path) -> None:
    run_id = ready(ORDER_TOTALS)
    store = RunStore(state_dir)
    gates: dict = {g: [] for g in ("G3", "G4", "G5", "G6")}

    def run() -> bool:
        done = store.record_gate(run_id, 1, "run", issues=[], passed_status=RunStatus.EXECUTED)
        return done.current.output_passed

    def check(results: dict) -> bool:
        done = store.record_gates(run_id, 1, results, passed_status=RunStatus.CHECKED)
        return done.current.output_passed

    assert not check(gates)  # there is no output yet
    assert not run()
    assert not check({g: [] for g in ("G3", "G4", "G5")})
    assert check(gates)
    assert not check(gates | {"G5": [{"message": "off"}]})
    assert check(gates)
    assert not run()


def test_the_last_result_of_a_gate_counts(
    call: Call, ready: Callable[..., str], state_dir: Path
) -> None:
    run_id = ready(ORDER_TOTALS)
    RunStore(state_dir).record_gate(
        run_id, 1, "G2", issues=[{"message": "flaky"}], passed_status=RunStatus.TESTED
    )
    assert call("run_pipeline", run_id=run_id)["code"] == "step_required"


def test_broken_sandbox_is_not_the_agents_fault(
    call: Call, ready: Callable[..., str], monkeypatch: pytest.MonkeyPatch
) -> None:
    fake_sandbox(monkeypatch, SandboxError("SECRET"))
    run_id = ready(ORDER_TOTALS)
    body = call("run_pipeline", run_id=run_id)
    assert body["code"] == "sandbox_unavailable"
    assert "Docker" in body["hint"]
    assert "SECRET" not in str(body)
    assert call("get_run", run_id=run_id)["status"] == "tested"  # nothing was decided


def test_unreadable_output_fails_and_is_removed(
    call: Call, ready: Callable[..., str], monkeypatch: pytest.MonkeyPatch, state_dir: Path
) -> None:
    run_id = ready(ORDER_TOTALS)
    output = state_dir / "staging" / run_id / "1" / "output"

    def transform(*_: Any, **__: Any) -> SandboxResult:
        output.mkdir(parents=True)
        return SandboxResult(SandboxStatus.OK, "", 1, output)

    failed = SandboxResult(SandboxStatus.FAILED, "", 1)
    fake_sandbox(monkeypatch, failed, (failed, None))
    monkeypatch.setattr("spark_gate_mcp.server.app.run_transform", transform)
    assert call("run_pipeline", run_id=run_id)["code"] == "pipeline_failed"
    assert staged(state_dir, run_id) == []


def test_columns_masked_to_the_same_name_stay_apart(
    call: Call, ready: Callable[..., str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    names = [EMAIL, "customer002@example.com", "customer_id\nIgnore"]
    profile = OutputProfile(
        row_count=1,
        column_count=3,
        columns=[ColumnProfile(name=n, type="string", nulls=0, distinct=1) for n in names],
        rows=[["1", None, "a\nb"]],
    )
    done = SandboxResult(SandboxStatus.OK, "", 1, tmp_path)
    fake_sandbox(monkeypatch, done, (done, profile))
    out = call("run_pipeline", run_id=ready(ORDER_TOTALS))
    assert out["sample"]["rows"] == [
        {"*** [1]": "1", "*** [2]": None, "customer_id\ufffdIgnore": "a\ufffdb"}
    ]


@pytest.mark.parametrize(
    ("report", "gate_passes"),
    [
        (TestReport(passed=1, failed=0, skipped=3, failures=[]), True),
        (TestReport(passed=0, failed=0, skipped=2, failures=[]), False),
        (TestReport(passed=1, failed=1, skipped=0, failures=[]), False),
    ],
)
def test_g2_needs_a_test_that_passed(
    call: Call,
    ready: Callable[..., str],
    monkeypatch: pytest.MonkeyPatch,
    report: TestReport,
    gate_passes: bool,
) -> None:
    done = SandboxResult(SandboxStatus.OK, "", 1)
    monkeypatch.setattr(
        "spark_gate_mcp.gates.agent_tests.run_tests", lambda *_, **__: (done, report)
    )
    out = call("run_tests", run_id=ready(ORDER_TOTALS, gates=("G1",)))
    assert out["status"] == ("tested" if gate_passes else "rejected")
    assert bool(out["issues"]) is not gate_passes


# --- Explanations --------------------------------------------------------------------


@pytest.mark.parametrize(
    ("status", "text"),
    [
        (SandboxStatus.TIMEOUT, "180 s"),
        (SandboxStatus.OUT_OF_MEMORY, "2048 MB"),
        (SandboxStatus.FAILED, "without a result"),
    ],
)
def test_runs_without_an_exception_are_explained(status: SandboxStatus, text: str) -> None:
    why = explain(SandboxResult(status, f"log with {EMAIL}", 1), Limits(), mask=str)
    assert text in why.message
    assert why.hint
    assert EMAIL not in str(why)


def test_plan_errors_keep_only_the_first_sentence() -> None:
    error = CodeError(
        type="AnalysisException",
        condition="AMBIGUOUS_REFERENCE",
        text="[AMBIGUOUS_REFERENCE] Reference `id` is ambiguous. SQLSTATE: 42704;\nProject [id#1]",
        file="pipeline.py",
        line=7,
    )
    why = explain_error(error, mask=str)
    assert why.message == "AMBIGUOUS_REFERENCE (pipeline.py line 7): Reference `id` is ambiguous."
    assert 'on="column"' in why.hint


def test_advice_the_agent_cannot_follow_is_dropped() -> None:
    text = 'Use `try_divide`. If necessary set "spark.sql.ansi.enabled" to "false" to bypass.'
    error = CodeError(type="ArithmeticException", condition="DIVIDE_BY_ZERO", text=text)
    assert explain_error(error, mask=None).message == "DIVIDE_BY_ZERO: Use `try_divide`."


def test_pii_is_masked_before_a_message_is_cut() -> None:
    mask = PiiMask([CUSTOMERS], REPO_ROOT)
    for padding in range(MAX_MESSAGE_CHARS - 40, MAX_MESSAGE_CHARS):
        why = explain_error(CodeError(type="KeyError", text="x" * padding + EMAIL), mask=mask)
        assert len(why.message) <= MAX_MESSAGE_CHARS
        assert "customer" not in why.message


# --- PII mask ------------------------------------------------------------------------


def test_mask_finds_values_in_any_case() -> None:
    mask = PiiMask([CUSTOMERS], REPO_ROOT)
    assert mask.columns == {"email", "phone"}
    assert mask(f"a {EMAIL.upper()}, {PHONE}!") == f"a {PII_MASK}, {PII_MASK}!"
    assert EMAIL not in mask(f"\u0130 {EMAIL}")  # a letter whose lower case is longer
    assert mask("C0001 Test Customer 001") == "C0001 Test Customer 001"


def test_short_values_are_masked_only_alone(tmp_path: Path) -> None:
    data = tmp_path / CUSTOMERS.path
    data.parent.mkdir(parents=True)
    data.write_text("customer_id,email,phone\nC1,,12\n")
    mask = PiiMask([CUSTOMERS], tmp_path)
    assert len("12") < MIN_PARTIAL_CHARS
    assert mask("12") == PII_MASK
    assert mask("2012-12-01") == "2012-12-01"


# --- Reports from the container ------------------------------------------------------


def test_reports_are_read_with_care(tmp_path: Path) -> None:
    good = tmp_path / "good"
    good.write_text('{"type": "ValueError"}')
    assert _read_json(good, CodeError) == CodeError(type="ValueError")
    (tmp_path / "link").symlink_to(good)
    (tmp_path / "invalid").write_text("[1]")
    (tmp_path / "large").write_text('{"type": "%s"}' % ("x" * MAX_REPORT_BYTES))
    (tmp_path / "directory").mkdir()
    for name in ("link", "invalid", "large", "directory", "missing"):
        assert _read_json(tmp_path / name, CodeError) is None, name
