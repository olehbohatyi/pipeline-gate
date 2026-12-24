"""SQLite store for runs, their attempts and gate results, and the audit log.

A run is the work on one pipeline. Every saved version of its code is an attempt, and gate
results belong to an attempt, so a new version starts with no gate passed.
"""

from __future__ import annotations

import hashlib
import json
import re
import secrets
import sqlite3
import threading
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

MAX_ATTEMPTS = 5
RUN_STEP = "run"  # the entry for run_pipeline among the gate results
OUTPUT_GATES = ("G3", "G4", "G5", "G6")
RUN_ID_RE = re.compile(r"^run_[0-9a-f]{16}$")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS runs (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    status TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    session TEXT NOT NULL,
    created_at TEXT NOT NULL
) STRICT;
CREATE TABLE IF NOT EXISTS attempts (
    run_id TEXT NOT NULL REFERENCES runs (id),
    number INTEGER NOT NULL,
    code TEXT NOT NULL,
    tests TEXT NOT NULL,
    saved_at TEXT NOT NULL,
    PRIMARY KEY (run_id, number)
) STRICT;
CREATE TABLE IF NOT EXISTS gate_results (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    gate TEXT NOT NULL,
    passed INTEGER NOT NULL,
    issues TEXT NOT NULL,
    checked_at TEXT NOT NULL,
    FOREIGN KEY (run_id, attempt) REFERENCES attempts (run_id, number)
) STRICT;
CREATE TABLE IF NOT EXISTS audit_log (
    id INTEGER PRIMARY KEY,
    time TEXT NOT NULL,
    tool TEXT NOT NULL,
    run_id TEXT,
    arguments_sha256 TEXT NOT NULL,
    result TEXT NOT NULL,
    approver TEXT
) STRICT;
CREATE TRIGGER IF NOT EXISTS audit_log_no_update BEFORE UPDATE ON audit_log
BEGIN SELECT RAISE(ABORT, 'the audit log is append-only'); END;
CREATE TRIGGER IF NOT EXISTS audit_log_no_delete BEFORE DELETE ON audit_log
BEGIN SELECT RAISE(ABORT, 'the audit log is append-only'); END;
"""


class RunStatus(StrEnum):
    SAVED = "saved"
    REJECTED = "rejected"  # the last step that ran did not pass
    VALIDATED = "validated"  # G1 passed
    TESTED = "tested"  # G2 passed
    EXECUTED = "executed"  # the output is in staging
    CHECKED = "checked"  # G3 to G6 passed on that output


class UnknownRun(Exception):
    pass


class AttemptsExhausted(Exception):
    def __init__(self, run_id: str) -> None:
        super().__init__(run_id)
        self.run_id = run_id


@dataclass(frozen=True)
class GateRecord:
    gate: str
    passed: bool
    issues: list[dict[str, Any]]
    checked_at: str


@dataclass(frozen=True)
class Attempt:
    number: int
    code: str
    tests: str
    saved_at: str
    gates: list[GateRecord]

    @property
    def code_sha256(self) -> str:
        return hashlib.sha256(self.code.encode()).hexdigest()

    def passed(self, gate: str) -> bool:
        """Whether the last check of this gate passed."""
        results = [g.passed for g in self.gates if g.gate == gate]
        return bool(results) and results[-1]

    @property
    def output_passed(self) -> bool:
        """Whether every output gate passed on the last output.

        Another run_pipeline replaces the output, so older results do not count.
        """
        steps = [g.gate for g in self.gates]
        if RUN_STEP not in steps:
            return False
        last_run = len(steps) - 1 - steps[::-1].index(RUN_STEP)
        results = {g.gate: g.passed for g in self.gates[last_run:]}
        return all(results.get(gate, False) for gate in (RUN_STEP, *OUTPUT_GATES))


@dataclass(frozen=True)
class Run:
    id: str
    name: str
    status: RunStatus
    created_at: str
    attempts: list[Attempt]

    @property
    def current(self) -> Attempt:
        return self.attempts[-1]

    @property
    def attempts_left(self) -> int:
        return MAX_ATTEMPTS - self.current.number


class RunStore:
    """One store per server process. The database is created on first use."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._session = secrets.token_hex(8)
        self._ready = False
        self._lock = threading.Lock()

    def save(self, name: str, code: str, tests: str) -> Run:
        """Store a new version: the next attempt of the pipeline's run, or a new run.

        Once a run is out of attempts, this process opens no other run for the pipeline.
        Otherwise an agent could reset the limit by itself; restarting the server is up to
        a human.
        """
        now = _now()
        with self._transaction() as db:
            row = db.execute(
                "SELECT id, attempt, session FROM runs WHERE name = ? ORDER BY rowid DESC LIMIT 1",
                (name,),
            ).fetchone()
            exhausted = row is not None and row["attempt"] >= MAX_ATTEMPTS
            if exhausted and row["session"] == self._session:
                raise AttemptsExhausted(row["id"])
            if row is None or exhausted:
                run_id, number = f"run_{secrets.token_hex(8)}", 1
                db.execute(
                    "INSERT INTO runs VALUES (?, ?, ?, ?, ?, ?)",
                    (run_id, name, RunStatus.SAVED, number, self._session, now),
                )
            else:
                run_id, number = row["id"], row["attempt"] + 1
                db.execute(
                    "UPDATE runs SET status = ?, attempt = ?, session = ? WHERE id = ?",
                    (RunStatus.SAVED, number, self._session, run_id),
                )
            db.execute(
                "INSERT INTO attempts VALUES (?, ?, ?, ?, ?)", (run_id, number, code, tests, now)
            )
            return _load(db, run_id)

    def get(self, run_id: str) -> Run:
        with self._transaction() as db:
            return _load(db, run_id)

    def record_gate(
        self,
        run_id: str,
        attempt: int,
        gate: str,
        *,
        issues: list[dict[str, Any]],
        passed_status: RunStatus,
    ) -> Run:
        """Store one gate result."""
        return self.record_gates(run_id, attempt, {gate: issues}, passed_status=passed_status)

    def record_gates(
        self,
        run_id: str,
        attempt: int,
        results: Mapping[str, list[dict[str, Any]]],
        *,
        passed_status: RunStatus,
    ) -> Run:
        """Store the issues of gates that ran together; a gate without issues passed.

        The results move the run only if no newer version was saved.
        """
        now = _now()
        status = RunStatus.REJECTED if any(results.values()) else passed_status
        with self._transaction() as db:
            db.executemany(
                "INSERT INTO gate_results (run_id, attempt, gate, passed, issues, checked_at)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                [
                    (run_id, attempt, gate, not issues, json.dumps(issues), now)
                    for gate, issues in results.items()
                ],
            )
            db.execute(
                "UPDATE runs SET status = ? WHERE id = ? AND attempt = ?",
                (status, run_id, attempt),
            )
            return _load(db, run_id)

    def audit(
        self,
        tool: str,
        arguments: Mapping[str, Any],
        result: str,
        *,
        run_id: str | None = None,
        approver: str | None = None,
    ) -> None:
        """Append one call. Arguments are stored as a hash only."""
        canonical = json.dumps(arguments, sort_keys=True, separators=(",", ":"), default=str)
        digest = hashlib.sha256(canonical.encode()).hexdigest()
        with self._transaction() as db:
            db.execute(
                "INSERT INTO audit_log (time, tool, run_id, arguments_sha256, result, approver)"
                " VALUES (?, ?, ?, ?, ?, ?)",
                (_now(), tool, run_id, digest, result, approver),
            )

    @contextmanager
    def _transaction(self) -> Iterator[sqlite3.Connection]:
        # Tools run in worker threads, so every operation gets its own connection.
        with self._lock:
            if not self._ready:
                self._directory.mkdir(mode=0o700, parents=True, exist_ok=True)
        db = sqlite3.connect(self._directory / "state.db", timeout=10, isolation_level=None)
        try:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA foreign_keys = ON")
            if not self._ready:
                db.executescript(f"BEGIN IMMEDIATE; {_SCHEMA} COMMIT;")
                self._ready = True
            db.execute("BEGIN IMMEDIATE")
            try:
                yield db
            except BaseException:
                db.execute("ROLLBACK")
                raise
            db.execute("COMMIT")
        finally:
            db.close()


def _load(db: sqlite3.Connection, run_id: str) -> Run:
    run = db.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
    if run is None:
        raise UnknownRun(run_id)
    gates: dict[int, list[GateRecord]] = {}
    for g in db.execute("SELECT * FROM gate_results WHERE run_id = ? ORDER BY id", (run_id,)):
        record = GateRecord(g["gate"], bool(g["passed"]), json.loads(g["issues"]), g["checked_at"])
        gates.setdefault(g["attempt"], []).append(record)
    attempts = [
        Attempt(a["number"], a["code"], a["tests"], a["saved_at"], gates.get(a["number"], []))
        for a in db.execute("SELECT * FROM attempts WHERE run_id = ? ORDER BY number", (run_id,))
    ]
    return Run(run["id"], run["name"], RunStatus(run["status"]), run["created_at"], attempts)


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")
