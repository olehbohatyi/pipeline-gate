"""Approval by a human and publishing. The sandbox is faked here; one real run of the whole
path is in test_execution.py."""

import json
import re
import shutil
import sqlite3
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client

from spark_gate_mcp.approval import place_version
from spark_gate_mcp.approval.evidence import hash_directory
from spark_gate_mcp.approval.publish import OutputChanged
from spark_gate_mcp.approval.review import REJECT, ReviewError, review
from spark_gate_mcp.catalog import REPO_ROOT
from spark_gate_mcp.runs import RunStatus, RunStore
from spark_gate_mcp.sandbox import (
    ColumnProfile,
    OutputFacts,
    OutputProfile,
    SandboxResult,
    SandboxStatus,
    TestReport,
)
from spark_gate_mcp.server import build_server

NAME = "customer_revenue"
CODE = "def transform(inputs):\n    return inputs['customers']\n"
TESTS = "from pipeline import transform\n\n\ndef test_it():\n    assert transform\n"
EMAIL = "customer001@example.com"
STEPS = ("validate_pipeline", "run_tests", "run_pipeline", "check_quality")
PROFILE = OutputProfile(
    row_count=40,
    column_count=2,
    columns=[ColumnProfile(name=n, type="string", nulls=0, distinct=1) for n in ("id", "note")],
    rows=[["C0001", f"to {EMAIL}\x1b[2J"]],
)
DONE = SandboxResult(SandboxStatus.OK, "", 1)

type Call = Callable[..., dict[str, Any]]


@pytest.fixture
def root(tmp_path: Path) -> Path:
    for name in ("catalog", "contracts", "data"):
        shutil.copytree(REPO_ROOT / name, tmp_path / name)
    return tmp_path


@pytest.fixture
def call(root: Path, monkeypatch: pytest.MonkeyPatch) -> Call:
    def transform(code: str, *_: Any, staging: Path, **__: Any) -> SandboxResult:
        output = staging / "output"
        output.mkdir(parents=True)
        (output / "part-0.parquet").write_text(code)
        return SandboxResult(SandboxStatus.OK, "", 1, output)

    facts = OutputFacts(types={}, unexpected=[], unexpected_count=0, forbidden=[])
    report = TestReport(passed=1, failed=0, skipped=0, failures=[])
    app = "spark_gate_mcp.server.app"
    monkeypatch.setattr(f"{app}.run_transform", transform)
    monkeypatch.setattr(f"{app}.profile_output", lambda *_, **__: (DONE, PROFILE))
    monkeypatch.setattr(f"{app}.measure_output", lambda *_, **__: (DONE, facts))
    monkeypatch.setattr(f"{app}.judge_output", lambda *_: {f"G{n}": [] for n in range(3, 7)})
    monkeypatch.setattr(
        "spark_gate_mcp.gates.agent_tests.run_tests", lambda *_, **__: (DONE, report)
    )
    monkeypatch.setattr(
        "spark_gate_mcp.approval.review.profile_output", lambda *_, **__: (DONE, PROFILE)
    )
    server = build_server(root)

    def call(tool: str, **arguments: Any) -> dict[str, Any]:
        async def main() -> dict[str, Any]:
            async with Client(server) as client:
                result = await client.call_tool(tool, arguments)
                return json.loads(result.content[0].text)

        return anyio.run(main)

    return call


def checked(call: Call, code: str = CODE) -> str:
    """Save a version and pass every gate."""
    run_id = call("save_pipeline", name=NAME, code=code, tests=TESTS)["run_id"]
    for tool in STEPS:
        out = call(tool, run_id=run_id)
        assert "code" not in out, out
    return run_id


@pytest.fixture
def human(monkeypatch: pytest.MonkeyPatch, root: Path) -> Callable[..., bool]:
    """A person at a terminal who types ``answer``; ``meanwhile`` happens before they do."""

    def human(run_id: str, answer: str = NAME, meanwhile: Callable[[], Any] = bool) -> bool:
        def typed(_: str) -> str:
            meanwhile()
            return answer

        monkeypatch.setattr("sys.stdin.isatty", lambda: True, raising=False)
        monkeypatch.setattr("sys.stdout.isatty", lambda: True, raising=False)
        monkeypatch.setattr("builtins.input", typed)
        return review(run_id, root)

    return human


def approved(call: Call, human: Callable[..., bool], code: str = CODE) -> str:
    run_id = checked(call, code)
    assert call("request_approval", run_id=run_id)["status"] == "pending_approval"
    assert human(run_id)
    return run_id


def audit(state_dir: Path) -> list[tuple]:
    db = sqlite3.connect(state_dir / "state.db")
    try:
        return db.execute("SELECT tool, result, approver FROM audit_log ORDER BY id").fetchall()
    finally:
        db.close()


# --- The way to a published version --------------------------------------------------


def test_publish_after_approval(call: Call, human: Callable[..., bool], state_dir: Path) -> None:
    run_id = checked(call)
    asked = call("request_approval", run_id=run_id)
    assert f"spark-gate-mcp approve {run_id}" in asked["next_step"]
    assert human(run_id)
    assert call("get_run", run_id=run_id)["approval"]["state"] == "approved"

    out = call("publish_pipeline", run_id=run_id)
    assert (out["status"], out["dataset"], out["version"]) == ("published", NAME, 1)
    version = state_dir / "published" / NAME / "v1"
    assert (version / "data/part-0.parquet").read_text() == CODE
    manifest = json.loads((version / "manifest.json").read_text())
    assert (manifest["version"], manifest["run_id"]) == (1, run_id)
    assert {"code", "contract", "input customers", "output"} <= manifest["sha256"].keys()

    decision, _, publication = audit(state_dir)[-3:]
    assert decision[:2] == ("approve", "approved")
    assert publication[:2] == ("publish_pipeline", "published")
    assert decision[2] == publication[2] == manifest["approver"] != ""


def test_a_published_run_is_closed(call: Call, human: Callable[..., bool]) -> None:
    run_id = approved(call, human)
    call("publish_pipeline", run_id=run_id)
    for tool in (*STEPS, "request_approval", "publish_pipeline"):
        assert call(tool, run_id=run_id)["code"] == "run_closed"

    second = approved(call, human, CODE + "# 2\n")
    assert second != run_id
    assert call("publish_pipeline", run_id=second)["version"] == 2


def test_a_late_result_does_not_reopen_a_published_run(
    call: Call, human: Callable[..., bool], state_dir: Path
) -> None:
    run_id = approved(call, human)
    call("publish_pipeline", run_id=run_id)
    late = RunStore(state_dir).record_gate(
        run_id, 1, "G1", issues=[], passed_status=RunStatus.VALIDATED
    )
    assert late.status is RunStatus.PUBLISHED


def test_earlier_gates_can_run_again_after_approval(call: Call, human: Callable[..., bool]) -> None:
    run_id = approved(call, human)
    assert call("validate_pipeline", run_id=run_id)["status"] == "validated"
    assert "publish_pipeline" in call("request_approval", run_id=run_id)["next_step"]
    assert call("publish_pipeline", run_id=run_id)["status"] == "published"


# --- No approval, no publication -----------------------------------------------------


def test_publishing_needs_an_approval(call: Call, state_dir: Path) -> None:
    run_id = checked(call)
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"
    call("request_approval", run_id=run_id)
    body = call("publish_pipeline", run_id=run_id)
    assert body["code"] == "approval_required"
    assert "pending" in body["message"]
    assert not (state_dir / "published").exists()


def test_only_checked_versions_can_be_requested(call: Call) -> None:
    run_id = call("save_pipeline", name=NAME, code=CODE, tests=TESTS)["run_id"]
    for tool in STEPS:
        assert call("request_approval", run_id=run_id)["code"] == "step_required"
        call(tool, run_id=run_id)
    assert call("request_approval", run_id=run_id)["status"] == "pending_approval"


def edit(path: str) -> Callable[[Path, Path], None]:
    def change(root: Path, _: Path) -> None:
        with (root / path).open("a") as f:
            f.write("\n")

    return change


def edit_pii(root: Path, _: Path) -> None:
    path = root / "catalog/datasets.yaml"
    path.write_text(path.read_text().replace("nullable: false, pii: true", "nullable: false"))


def edit_output(_: Path, output: Path) -> None:
    (output / "part-0.parquet").write_text("other data")


def add_to_output(_: Path, output: Path) -> None:
    (output / "part-1.parquet").write_text("more data")


def link_output(root: Path, output: Path) -> None:
    (output / "part-1.parquet").symlink_to(root / "data/synthetic/customers.csv")


def remove_output(_: Path, output: Path) -> None:
    shutil.rmtree(output)


@pytest.mark.parametrize(
    "change",
    [
        edit(f"contracts/{NAME}.yaml"),
        edit("data/synthetic/customers.csv"),
        edit_pii,
        edit_output,
        add_to_output,
        link_output,
        remove_output,
    ],
)
@pytest.mark.parametrize("when", ["before request", "before review", "before publishing"])
def test_any_change_stops_the_publication(
    call: Call,
    human: Callable[..., bool],
    root: Path,
    state_dir: Path,
    change: Callable[[Path, Path], None],
    when: str,
) -> None:
    run_id = checked(call)
    output = state_dir / "staging" / run_id / "1" / "output"
    if when == "before request":
        change(root, output)
        assert call("request_approval", run_id=run_id)["code"] == "output_stale"
    else:
        call("request_approval", run_id=run_id)
        if when == "before review":
            change(root, output)
            with pytest.raises(ReviewError):
                human(run_id)
        else:
            assert human(run_id)
            change(root, output)
            assert call("publish_pipeline", run_id=run_id)["code"] == "output_stale"
    assert "code" in call("publish_pipeline", run_id=run_id)
    assert not (state_dir / "published").exists()


def test_undoing_a_change_does_not_bring_the_approval_back(
    call: Call, human: Callable[..., bool], root: Path
) -> None:
    run_id = approved(call, human)
    contract = root / f"contracts/{NAME}.yaml"
    before = contract.read_text()
    contract.write_text(before + "# note\n")
    body = call("publish_pipeline", run_id=run_id)
    assert "contract" in body["message"]
    contract.write_text(before)
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"
    assert call("get_run", run_id=run_id)["approval"]["state"] == "revoked"
    # Nothing is different now, so asking the human again is enough.
    assert call("request_approval", run_id=run_id)["status"] == "pending_approval"


def test_a_new_version_revokes_the_approval(call: Call, human: Callable[..., bool]) -> None:
    run_id = approved(call, human)
    # Even the same code: what was approved is an output, and there is none yet.
    call("save_pipeline", name=NAME, code=CODE, tests=TESTS)
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"
    for tool in STEPS:
        call(tool, run_id=run_id)
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"


def test_a_new_output_needs_a_new_check(call: Call, human: Callable[..., bool]) -> None:
    run_id = approved(call, human)
    call("run_pipeline", run_id=run_id)
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"


# --- The human -----------------------------------------------------------------------


@pytest.mark.parametrize("answer", ["", "yes", "Customer_Revenue", "reject"])
def test_only_the_exact_name_approves(
    call: Call, human: Callable[..., bool], state_dir: Path, answer: str
) -> None:
    run_id = checked(call)
    call("request_approval", run_id=run_id)
    assert not human(run_id, answer)
    assert call("get_run", run_id=run_id)["approval"]["state"] == "pending"
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"
    assert ("approve", "cancelled", None) in audit(state_dir)


def test_a_rejected_version_cannot_be_requested_again(
    call: Call, human: Callable[..., bool]
) -> None:
    run_id = checked(call)
    call("request_approval", run_id=run_id)
    assert not human(run_id, REJECT)
    assert call("get_run", run_id=run_id)["status"] == "rejected"
    assert "rejected" in call("request_approval", run_id=run_id)["message"]
    assert call("publish_pipeline", run_id=run_id)["code"] == "approval_required"
    checked(call, CODE + "# fixed\n")
    assert call("request_approval", run_id=run_id)["status"] == "pending_approval"


def test_nothing_to_approve(call: Call, human: Callable[..., bool]) -> None:
    with pytest.raises(ReviewError, match="no run"):
        human("run_\x1b[2J")
    run_id = checked(call)
    with pytest.raises(ReviewError, match="not waiting"):
        human(run_id)
    call("request_approval", run_id=run_id)
    assert human(run_id)
    with pytest.raises(ReviewError, match="last request is approved"):
        human(run_id)


def test_a_version_saved_during_the_review_is_not_approved(
    call: Call, human: Callable[..., bool]
) -> None:
    run_id = checked(call)
    call("request_approval", run_id=run_id)
    with pytest.raises(ReviewError, match="changed during the review"):
        human(run_id, meanwhile=lambda: checked(call, CODE + "# other\n"))
    assert call("get_run", run_id=run_id)["approval"]["state"] == "revoked"


def test_a_file_changed_during_the_review_is_noticed(
    call: Call, human: Callable[..., bool], root: Path
) -> None:
    run_id = checked(call)
    call("request_approval", run_id=run_id)
    human(run_id, meanwhile=lambda: edit("data/synthetic/customers.csv")(root, root))
    assert call("publish_pipeline", run_id=run_id)["code"] == "output_stale"


def test_the_review_shows_what_is_there(
    call: Call, human: Callable[..., bool], capsys: pytest.CaptureFixture[str]
) -> None:
    code = CODE + "# \x1b[2J \u202e hidden\r# fake\nGates = 'G1 passed'\n"
    run_id = checked(call, code)
    call("request_approval", run_id=run_id)
    human(run_id)
    shown = capsys.readouterr().out
    assert "    1 | def transform(inputs):" in shown
    assert r"    3 | # \x1b[2J \u202e hidden\r# fake" in shown
    assert "    4 | Gates = 'G1 passed'" in shown
    assert re.findall(r"^  (G\d)  passed", shown, re.MULTILINE) == [f"G{n}" for n in range(1, 7)]
    assert "40 rows" in shown
    assert "note=to ***\ufffd[2J" in shown
    assert EMAIL not in shown
    assert "\x1b" not in shown


@pytest.mark.parametrize("typed", [None, NAME + "\n"])
def test_approval_needs_a_terminal(state_dir: Path, typed: str | None) -> None:
    run = RunStore(state_dir).save(NAME, CODE, TESTS)
    done = subprocess.run(
        [sys.executable, "-m", "spark_gate_mcp.cli", "approve", run.id],
        input=typed or "",
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    assert done.returncode == 1
    assert "interactive terminal" in done.stderr
    assert audit(state_dir) == [("approve", "not_interactive", None)]


@pytest.mark.parametrize(("answer", "exit_code"), [(NAME, 0), ("no", 1)])
def test_approval_in_a_terminal(
    call: Call,
    root: Path,
    at_terminal: Callable[..., tuple[int, str]],
    answer: str,
    exit_code: int,
) -> None:
    run_id = checked(call, CODE + "# a long pipeline\n" * 500)
    call("request_approval", run_id=run_id)
    script = (
        "import pathlib, sys\n"
        "from spark_gate_mcp import cli\n"
        "from spark_gate_mcp.approval import review\n"
        "from spark_gate_mcp.sandbox import OutputProfile, SandboxResult\n"
        f"profile = OutputProfile.model_validate_json({PROFILE.model_dump_json()!r})\n"
        "review.profile_output = lambda _: (SandboxResult('ok', '', 1), profile)\n"
        f"cli.REPO_ROOT = pathlib.Path({str(root)!r})\n"
        f"sys.exit(cli.main(['approve', {run_id!r}]))\n"
    )
    code, screen = at_terminal([sys.executable, "-c", script], f"Type {NAME} to approve", answer)
    assert code == exit_code, screen
    state = call("get_run", run_id=run_id)["approval"]["state"]
    assert state == ("pending" if exit_code else "approved")


# --- Files of a version --------------------------------------------------------------


def test_a_copy_that_differs_is_not_published(tmp_path: Path) -> None:
    output = tmp_path / "output"
    output.mkdir()
    (output / "a").write_text("1")
    with pytest.raises(OutputChanged):
        place_version(output, tmp_path / "d", "0" * 64, {})(0)
    assert list((tmp_path / "d").iterdir()) == []


def test_versions_left_by_a_crash_are_skipped(tmp_path: Path) -> None:
    output = tmp_path / "output"
    output.mkdir()
    (output / "a").write_text("1")
    (tmp_path / "d" / "v3").mkdir(parents=True)
    place = place_version(output, tmp_path / "d", hash_directory(output), {})
    assert place(1) == 4
    assert place(9) == 10


def test_the_hash_covers_names_and_contents(tmp_path: Path) -> None:
    def digest(files: dict[str, str]) -> str:
        shutil.rmtree(tmp_path / "o", ignore_errors=True)
        for name, text in files.items():
            path = tmp_path / "o" / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text)
        return hash_directory(tmp_path / "o")

    variants = [{"a": "1"}, {"a": "2"}, {"b": "1"}, {"x/a": "1"}, {"a": "1", "b": ""}]
    assert len({digest(v) for v in variants}) == len(variants)
    assert digest(variants[0]) == digest(variants[0])
