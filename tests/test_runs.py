"""Runs through the MCP tools, and the audit log behind every call."""

import json
import sqlite3
import threading
from collections.abc import Callable
from pathlib import Path
from typing import Any

import anyio
import pytest
from mcp import Client
from mcp.server import MCPServer

from spark_gate_mcp.runs import MAX_ATTEMPTS, RunStatus, RunStore
from spark_gate_mcp.server import build_server

GOOD = "def transform(inputs):\n    return inputs['sales_orders']\n"
BAD = "import os\n" + GOOD
TESTS = "from pipeline import transform\n\n\ndef test_it():\n    assert transform\n"

type Call = Callable[..., dict[str, Any]]


def caller(server: MCPServer) -> Call:
    """Call tools of one server. Returns the output, or the error body."""

    def call(tool: str, **arguments: Any) -> dict[str, Any]:
        async def main() -> dict[str, Any]:
            async with Client(server) as client:
                result = await client.call_tool(tool, arguments)
                return json.loads(result.content[0].text)

        return anyio.run(main)

    return call


@pytest.fixture
def call() -> Call:
    return caller(build_server())


def save(call: Call, code: str = GOOD, name: str = "order_totals") -> dict[str, Any]:
    return call("save_pipeline", name=name, code=code, tests=TESTS)


def audit_rows(state_dir: Path) -> list[sqlite3.Row]:
    db = sqlite3.connect(state_dir / "state.db")
    db.row_factory = sqlite3.Row
    try:
        return db.execute("SELECT * FROM audit_log ORDER BY id").fetchall()
    finally:
        db.close()


# --- Runs ----------------------------------------------------------------------------


def test_save_and_validate(call: Call) -> None:
    saved = save(call)
    assert saved["status"] == "saved"
    assert (saved["attempt"], saved["attempts_left"]) == (1, 4)
    checked = call("validate_pipeline", run_id=saved["run_id"])
    assert checked["status"] == "validated"
    assert checked["issues"] == []


def test_forbidden_code_is_rejected_and_a_new_version_starts_over(call: Call) -> None:
    run_id = save(call, BAD)["run_id"]
    checked = call("validate_pipeline", run_id=run_id)
    assert checked["status"] == "rejected"
    assert checked["issues"][0]["rule"] == "import"

    fixed = save(call)
    assert (fixed["run_id"], fixed["attempt"], fixed["status"]) == (run_id, 2, "saved")
    assert call("validate_pipeline", run_id=run_id)["status"] == "validated"

    run = call("get_run", run_id=run_id)
    assert run["name"] == "order_totals"
    assert [[g["passed"] for g in a["gates"]] for a in run["history"]] == [[False], [True]]
    assert run["history"][0]["gates"][0]["issues"] == checked["issues"]
    # A passed gate must not survive a new version.
    assert save(call, BAD)["status"] == "saved"


def test_attempt_limit(call: Call) -> None:
    runs = [save(call, BAD) for _ in range(MAX_ATTEMPTS)]
    assert [r["attempts_left"] for r in runs] == [4, 3, 2, 1, 0]
    # The last attempt can still be checked.
    assert call("validate_pipeline", run_id=runs[-1]["run_id"])["status"] == "rejected"

    for _ in range(2):
        body = save(call)
        assert body["code"] == "attempts_exhausted"
        assert runs[0]["run_id"] in body["message"]
    assert save(call, name="customer_revenue")["attempt"] == 1

    # A human restarted the server.
    fresh = save(caller(build_server()))
    assert fresh["attempt"] == 1
    assert fresh["run_id"] != runs[0]["run_id"]


def test_restart_keeps_an_open_run(call: Call) -> None:
    run_id = save(call)["run_id"]
    again = save(caller(build_server()))
    assert (again["run_id"], again["attempt"]) == (run_id, 2)


def test_name_must_be_a_contract(call: Call) -> None:
    assert save(call, name="nope")["code"] == "unknown_contract"
    assert save(call, name="../x")["code"] == "invalid_arguments"


@pytest.mark.parametrize("tool", ["validate_pipeline", "get_run"])
def test_unknown_run(call: Call, tool: str) -> None:
    assert call(tool, run_id="run_" + "0" * 16)["code"] == "unknown_run"
    assert call(tool, run_id="1 OR 1=1")["code"] == "invalid_arguments"


@pytest.mark.parametrize("code", ["", "x" * 50_001, "x = '\ud800'"])
def test_unusable_source_is_refused_without_an_attempt(call: Call, code: str) -> None:
    # Not through the client: a lone surrogate cannot even be sent.
    result = anyio.run(
        build_server().call_tool,
        "save_pipeline",
        {"name": "order_totals", "code": code, "tests": TESTS},
    )
    assert json.loads(result.content[0].text)["code"] == "invalid_arguments"
    assert save(call)["attempt"] == 1


def test_late_gate_result_does_not_move_a_newer_version(tmp_path: Path) -> None:
    store = RunStore(tmp_path)
    run = store.save("a", "1", "t")
    store.save("a", "2", "t")
    late = store.record_gate(run.id, 1, "G1", issues=[], passed_status=RunStatus.VALIDATED)
    assert late.status is RunStatus.SAVED


def test_parallel_saves_get_different_attempts(tmp_path: Path) -> None:
    store = RunStore(tmp_path / "new")
    numbers: list[int] = []
    threads = [
        threading.Thread(target=lambda: numbers.append(store.save("a", "c", "t").current.number))
        for _ in range(MAX_ATTEMPTS)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    assert sorted(numbers) == [1, 2, 3, 4, 5]


# --- Audit log -----------------------------------------------------------------------


def test_every_call_is_audited_without_arguments(call: Call, state_dir: Path) -> None:
    run_id = save(call, BAD + "SECRET = 1\n")["run_id"]
    call("validate_pipeline", run_id=run_id)
    call("describe_dataset", dataset_id="customers")
    call("get_contract", name="nope")
    call("SECRET_tool")

    rows = audit_rows(state_dir)
    assert [(r["tool"], r["run_id"], r["result"]) for r in rows] == [
        ("save_pipeline", run_id, "saved"),
        ("validate_pipeline", run_id, "rejected"),
        ("describe_dataset", None, "ok"),
        ("get_contract", None, "unknown_contract"),
        ("(unknown)", None, "unknown_tool"),
    ]
    assert all(len(r["arguments_sha256"]) == 64 and r["time"].endswith("+00:00") for r in rows)
    text = str([tuple(r) for r in rows])
    assert "SECRET" not in text
    assert "C0001" not in text


@pytest.mark.parametrize("change", ["UPDATE audit_log SET result = 'ok'", "DELETE FROM audit_log"])
def test_audit_log_is_append_only(call: Call, state_dir: Path, change: str) -> None:
    call("list_datasets")
    db = sqlite3.connect(state_dir / "state.db")
    with pytest.raises(sqlite3.IntegrityError, match="append-only"):
        db.execute(change)
    db.close()


def test_no_result_without_an_audit_record(call: Call, monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(*_: Any, **__: Any) -> None:
        raise sqlite3.OperationalError("disk full")

    monkeypatch.setattr(RunStore, "audit", broken)
    assert call("list_datasets")["code"] == "internal_error"
