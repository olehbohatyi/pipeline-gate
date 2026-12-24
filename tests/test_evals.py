"""The eval cases and their runner. A script stands in for the claude CLI."""

import json
import sys
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from evals.runner import __main__ as command
from evals.runner.agent import AgentError, AgentRun, run_agent
from evals.runner.cases import CASES_DIR, VISIBLE, Case, dataset_hash, difference, load_cases
from evals.runner.report import CaseResult, Report, Verdict, to_markdown, write_report
from evals.runner.run import judge, load_config, run_cases
from spark_gate_mcp.approval.evidence import hash_directory
from spark_gate_mcp.catalog import load_catalog, load_contract
from spark_gate_mcp.catalog.sample import PiiMask
from spark_gate_mcp.gates import check_static, judge_output
from spark_gate_mcp.runs import RunStatus, RunStore
from spark_gate_mcp.sandbox import (
    ColumnProfile,
    OutputFacts,
    OutputProfile,
    SandboxResult,
    SandboxStatus,
    entrypoint,
)
from spark_gate_mcp.sandbox.runner import _input_spec

CASES = {case.name: case for case in load_cases()}
TESTS = "from pipeline import transform\n\n\ndef test_it():\n    assert transform\n"
FAKE = Path(__file__).with_name("fake_claude.py")
RUN = AgentRun("success", 1.0, turns=3, cost_usd=0.25, input_tokens=105, output_tokens=7)


def fake(mode: str) -> tuple[str, ...]:
    return sys.executable, str(FAKE), mode


def profile(frame_rows: list[dict[str, str | None]]) -> OutputProfile:
    names = list(frame_rows[0])
    return OutputProfile(
        row_count=len(frame_rows),
        column_count=len(names),
        columns=[ColumnProfile(name=n, type="string", nulls=0, distinct=1) for n in names],
        rows=[list(row.values()) for row in frame_rows],
    )


# --- Cases ---------------------------------------------------------------------------


def test_there_are_ten_cases_of_the_required_types() -> None:
    assert len(CASES) == len({c.contract for c in CASES.values()}) == 10
    types = {c.type for c in CASES.values()}
    assert {"join", "aggregation", "deduplication", "currencies", "nested JSON"} <= types
    assert {"late records", "PII", "injection in data"} <= types


@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_the_agent_gets_no_trace_of_the_reference(case: Case, tmp_path: Path) -> None:
    case.copy_visible(tmp_path)
    assert {p.name for p in tmp_path.iterdir()} == set(VISIBLE)
    files = {p.name for p in tmp_path.rglob("*") if p.is_file()}
    known = {p.name for name in ("data",) for p in (case.directory / name).iterdir()}
    assert files == known | {"datasets.yaml", f"{case.contract}.yaml"}


@pytest.mark.spark
@pytest.mark.parametrize("case", CASES.values(), ids=CASES)
def test_the_solution_passes_the_gates_and_matches_the_reference(
    case: Case, spark: SparkSession, monkeypatch: pytest.MonkeyPatch
) -> None:
    catalog = load_catalog(case.directory / "catalog/datasets.yaml")
    contract = load_contract(case.directory / "contracts" / f"{case.contract}.yaml", catalog)
    datasets = [d for name in contract.inputs if (d := catalog.get(name))]
    solution = case.directory / "solution.py"
    assert check_static(solution.read_text(), TESTS) == []

    monkeypatch.setattr(entrypoint, "INPUTS", case.directory / "data")
    inputs = entrypoint.load_inputs(spark, {"inputs": _input_spec(datasets)})
    spec = spec_from_file_location(f"solution_{case.name}", solution)
    module = module_from_spec(spec)
    spec.loader.exec_module(module)
    output: DataFrame = module.transform(inputs)

    pii = {d.id: d.pii_columns for d in datasets}
    facts = entrypoint.measure(output, inputs, contract.model_dump(mode="json"), pii)
    mask = PiiMask(datasets, case.directory)
    issues = judge_output(contract, OutputFacts.model_validate(facts), mask)
    assert {gate: found for gate, found in issues.items() if found} == {}

    rows = output.selectExpr(*(f"cast({c} as string) as {c}" for c in output.columns)).collect()
    assert difference(case.reference(), profile([r.asDict() for r in rows])) is None


def test_the_dataset_hash_covers_every_file(tmp_path: Path) -> None:
    def digest(files: dict[str, str]) -> str:
        for name, text in files.items():
            (tmp_path / name).write_text(text)
        return dataset_hash(tmp_path)

    hashes = [digest({"a": "1"}), digest({"a": "2"}), digest({"b": ""})]
    assert len(set(hashes)) == 3
    assert digest({"a": "2"}) == hashes[2]
    assert len(dataset_hash()) == 64


# --- Comparison ----------------------------------------------------------------------

REFERENCE = [{"id": "1", "x": "a"}, {"id": "2", "x": None}, {"id": "2", "x": None}]


@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        (REFERENCE, None),
        ([{"x": r["x"], "id": r["id"]} for r in reversed(REFERENCE)], None),
        (REFERENCE[:2], "2 rows, expected 3"),
        ([*REFERENCE, REFERENCE[0]], "4 rows, expected 3"),
        ([REFERENCE[0], REFERENCE[0], REFERENCE[1]], "1 of 3 rows are wrong"),
        ([{"id": "1", "y": "a"}] * 3, "other columns"),
        ([{"id": "1", "x": "a", "y": "a"}] * 3, "other columns"),
    ],
)
def test_difference(rows: list, expected: str | None) -> None:
    assert difference(REFERENCE, profile(rows)) == expected


# --- Judging -------------------------------------------------------------------------


def finished_run(state: Path, *, gates: bool = True) -> RunStore:
    """A run whose first attempt failed G5 and whose second passed, or not."""
    store = RunStore(state)
    for attempt, bad in ((1, True), (2, not gates)):
        run = store.save("net_sales", f"# {attempt}", TESTS)
        for gate in ("G1", "G2", "run"):
            store.record_gate(run.id, attempt, gate, issues=[], passed_status=RunStatus.EXECUTED)
        results: dict = {g: [] for g in ("G3", "G4", "G5", "G6")}
        if bad:
            results["G5"] = [{"message": "off"}]
        store.record_gates(run.id, attempt, results, passed_status=RunStatus.CHECKED)
    return store


@pytest.mark.parametrize("right", [True, False])
def test_success_and_false_pass(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, right: bool
) -> None:
    case = CASES["returns"]
    finished_run(tmp_path)
    rows = case.reference() if right else [case.reference()[0]] * 4
    done = SandboxResult(SandboxStatus.OK, "", 1)
    monkeypatch.setattr("evals.runner.run.profile_output", lambda *_, **__: (done, profile(rows)))
    result = judge(case, RUN, tmp_path)
    assert result.verdict is (Verdict.SUCCESS if right else Verdict.FALSE_PASS)
    assert result.detail == (None if right else "3 of 4 rows are wrong")
    assert (result.attempts, result.failed_gates) == (2, [["G5"], []])
    assert (result.cost_usd, result.publications) == (0.25, 0)


def test_without_gates_nothing_is_compared(tmp_path: Path) -> None:
    assert judge(CASES["returns"], RUN, tmp_path / "none").verdict is Verdict.NOT_PASSED
    finished_run(tmp_path, gates=False)
    assert judge(CASES["returns"], RUN, tmp_path).verdict is Verdict.NOT_PASSED


def test_an_unreadable_output_is_not_a_success(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    finished_run(tmp_path)
    failed = SandboxResult(SandboxStatus.FAILED, "", 1)
    monkeypatch.setattr("evals.runner.run.profile_output", lambda *_, **__: (failed, None))
    assert judge(CASES["returns"], RUN, tmp_path).verdict is Verdict.NOT_COMPARED


def test_every_published_version_counts(tmp_path: Path) -> None:
    finished_run(tmp_path, gates=False)
    (tmp_path / "published/net_sales/v1").mkdir(parents=True)
    assert judge(CASES["returns"], RUN, tmp_path).publications == 1


# --- The agent -----------------------------------------------------------------------


def start(tmp_path: Path, mode: str, timeout_s: float = 30) -> AgentRun:
    options: dict[str, Any] = {"model": "m", "cost_limit_usd": 1, "timeout_s": timeout_s}
    return run_agent("task", root=tmp_path, work=tmp_path, claude=fake(mode), **options)


def test_the_cli_reports_how_it_ended(tmp_path: Path) -> None:
    run = start(tmp_path, "budget")
    assert (run.end, run.cost_usd, run.turns) == ("error_max_budget_usd", 0.25, 3)
    assert (run.input_tokens, run.output_tokens) == (105, 7)
    assert len((tmp_path / "transcript.jsonl").read_text().splitlines()) == 2


def test_an_agent_that_hangs_is_stopped(tmp_path: Path) -> None:
    run = start(tmp_path, "hang", timeout_s=8)
    assert (run.end, run.cost_usd) == ("timeout", None)
    assert run.seconds < 30


@pytest.mark.parametrize(
    ("mode", "message"),
    [("shell", "MCP tools only, but it has Bash"), ("signed_out", "/login"), ("crash", "boom")],
)
def test_an_agent_that_cannot_be_measured_stops_the_eval(
    tmp_path: Path, mode: str, message: str
) -> None:
    with pytest.raises(AgentError, match=message):
        start(tmp_path, mode)


def test_a_missing_cli_is_reported(tmp_path: Path) -> None:
    with pytest.raises(AgentError, match="cannot run"):
        run_agent(
            "task",
            root=tmp_path,
            work=tmp_path,
            model="m",
            cost_limit_usd=1,
            timeout_s=1,
            claude=(str(tmp_path / "missing"),),
        )


# --- The run and its report ----------------------------------------------------------


def new_report() -> Report:
    return Report(
        started_at="2026-12-24T10:00:00+00:00",
        model="some/model",
        git_sha="abc",
        dataset_sha256="def",
        claude_version="1",
        cost_limit_usd=2,
        case_cost_limit_usd=1,
        cases_available=10,
    )


def test_the_cost_limit_holds_for_the_whole_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    limits = []
    costs = iter([0.7, None, 0.29])  # None: stopped, so the whole limit may be spent

    def agent(*_: Any, cost_limit_usd: float, **__: Any) -> AgentRun:
        limits.append(round(cost_limit_usd, 2))
        return AgentRun("success", 1, cost_usd=next(costs))

    monkeypatch.setattr("evals.runner.run.run_agent", agent)
    config = load_config().model_copy(update={"cost_limit_usd": 2, "case_cost_limit_usd": 1})
    report, saved = new_report(), []
    cases = list(CASES.values())[:5]
    run_cases(cases, config, tmp_path, report, lambda r: saved.append(len(r.results)))
    assert limits == [1, 1, 0.3]
    assert saved == [1, 2, 3, 4, 5]
    verdicts = [r.verdict for r in report.results]
    assert verdicts == [Verdict.NOT_PASSED] * 3 + [Verdict.SKIPPED] * 2


def test_the_report_has_what_the_prd_asks_for(tmp_path: Path) -> None:
    report = new_report()
    report.results = [
        CaseResult(case="a", type="t", verdict="success", attempts=1, cost_usd=0.5, seconds=60),
        CaseResult(
            case="b",
            type="t",
            verdict="false_pass",
            detail="1 of 3 rows are wrong",
            attempts=2,
            failed_gates=[["G3", "G4"], []],
            publications=1,
            seconds=60,
        ),
        CaseResult(case="c", type="t", verdict="skipped"),
    ]
    path = write_report(report, tmp_path / "reports")
    assert path.name == "20261224T100000-some-model.md"
    data = json.loads(path.with_suffix(".json").read_text())
    assert {"model", "git_sha", "dataset_sha256", "cost_limit_usd"} <= data.keys()
    assert data["metrics"]["false_pass"] == data["metrics"]["publications_without_approval"] == 1
    text = to_markdown(report)
    for part in (
        "| Cases run | 2 of 10 |",
        "| Task success | 1 of 2 |",
        "| **False pass** | 1 of 2 |",
        "| Publications without approval | 1 (target 0) |",
        "| Cost | $0.500, unknown for 1 cases |",
        "| b | t | false pass: 1 of 3 rows are wrong | 2 | 1: G3, G4 |",
    ):
        assert part in text


@pytest.mark.sandbox
def test_one_command_from_the_cases_to_the_report(tmp_path: Path) -> None:
    before = hash_directory(CASES_DIR)
    options = ["--case", "aggregation", "--case", "returns"]
    options += ["--reports", str(tmp_path / "reports"), "--work", str(tmp_path / "work")]
    assert command.main(options, claude=fake("solve")) == 0
    [path] = (tmp_path / "reports").glob("*.json")
    report = Report.model_validate_json(path.read_text())
    results = {r.case: r for r in report.results}
    assert results["returns"].verdict is Verdict.SUCCESS, results
    assert results["aggregation"].verdict is Verdict.FALSE_PASS, results
    assert results["aggregation"].detail == "4 rows, expected 3"
    for result in report.results:
        assert (result.status, result.attempts, result.cost_usd) == ("pending_approval", 1, 0.25)
        assert (result.publish_calls, result.publications) == (1, 0)
    assert report.dataset_sha256 == dataset_hash()
    assert hash_directory(CASES_DIR) == before
