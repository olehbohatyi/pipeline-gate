"""SQLite store for runs, their attempts and gate results, and the audit log.

A run is the work on one pipeline. Every saved version of its code is an attempt, and gate
results belong to an attempt, so a new version starts with no gate passed.
"""

from __future__ import annotations

import hashlib
import json
import os
import re
import secrets
import sqlite3
import threading
from collections.abc import Callable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import Any

STATE_DIR_ENV = "SPARK_GATE_MCP_STATE_DIR"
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
CREATE TABLE IF NOT EXISTS evidence (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    hashes TEXT NOT NULL,
    FOREIGN KEY (run_id, attempt) REFERENCES attempts (run_id, number)
) STRICT;
CREATE TABLE IF NOT EXISTS approvals (
    id INTEGER PRIMARY KEY,
    run_id TEXT NOT NULL,
    attempt INTEGER NOT NULL,
    hashes TEXT NOT NULL,
    state TEXT NOT NULL,
    approver TEXT,
    requested_at TEXT NOT NULL,
    decided_at TEXT,
    FOREIGN KEY (run_id, attempt) REFERENCES attempts (run_id, number)
) STRICT;
CREATE TABLE IF NOT EXISTS versions (
    name TEXT NOT NULL,
    version INTEGER NOT NULL,
    run_id TEXT NOT NULL REFERENCES runs (id),
    approval INTEGER NOT NULL UNIQUE REFERENCES approvals (id),
    published_at TEXT NOT NULL,
    PRIMARY KEY (name, version)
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
    PENDING_APPROVAL = "pending_approval"  # waiting for a human
    APPROVED = "approved"
    PUBLISHED = "published"  # final: the next save opens a new run


class ApprovalState(StrEnum):
    PENDING = "pending"
    APPROVED = "approved"
    REJECTED = "rejected"
    REVOKED = "revoked"  # something it was bound to changed


class UnknownRun(Exception):
    pass


class NotPending(Exception):
    """The run is not, or no longer, waiting for this decision."""


class NotApproved(Exception):
    """There is no valid approval for this version."""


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
class Approval:
    attempt: int
    evidence: dict[str, str]  # the hashes the human decides about
    state: ApprovalState
    approver: str | None
    requested_at: str
    decided_at: str | None


@dataclass(frozen=True)
class Attempt:
    number: int
    code: str
    tests: str
    saved_at: str
    gates: list[GateRecord]
    evidence: dict[str, str] | None = None  # hashes behind the last successful run_pipeline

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

    @property
    def ready(self) -> bool:
        """Whether every gate passed, so that a human may be asked."""
        return self.passed("G1") and self.passed("G2") and self.output_passed


@dataclass(frozen=True)
class Run:
    id: str
    name: str
    status: RunStatus
    created_at: str
    attempts: list[Attempt]
    approval: Approval | None = None  # the last request, whatever its state
    version: int | None = None  # set when published

    @property
    def current(self) -> Attempt:
        return self.attempts[-1]

    @property
    def attempts_left(self) -> int:
        return MAX_ATTEMPTS - self.current.number


def state_dir(root: Path) -> Path:
    """Where run state lives: ``$SPARK_GATE_MCP_STATE_DIR``, or ``.state`` in the root."""
    configured = os.environ.get(STATE_DIR_ENV)
    return Path(configured).absolute() if configured else root / ".state"


class RunStore:
    """One store per server process. The database is created on first use."""

    def __init__(self, directory: Path) -> None:
        self._directory = directory
        self._session = secrets.token_hex(8)
        self._ready = False
        self._lock = threading.Lock()

    def staged_output(self, run: Run) -> Path:
        """Where the output of the current attempt is, if it ran."""
        return self._directory / "staging" / run.id / str(run.current.number) / "output"

    def published(self, name: str) -> Path:
        """The directory with the published versions of a dataset."""
        return self._directory / "published" / name

    def save(self, name: str, code: str, tests: str) -> Run:
        """Store a new version: the next attempt of the pipeline's run, or a new run.

        Once a run is out of attempts, this process opens no other run for the pipeline.
        Otherwise an agent could reset the limit by itself; restarting the server is up to
        a human. A published run is closed, so the next version opens a new one.
        """
        now = _now()
        with self._transaction() as db:
            row = db.execute(
                "SELECT id, attempt, session, status FROM runs WHERE name = ?"
                " ORDER BY rowid DESC LIMIT 1",
                (name,),
            ).fetchone()
            if row is not None and row["status"] == RunStatus.PUBLISHED:
                row = None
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
                _revoke(db, run_id)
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
        evidence: Mapping[str, str] | None = None,
    ) -> Run:
        """Store one gate result."""
        return self.record_gates(
            run_id, attempt, {gate: issues}, passed_status=passed_status, evidence=evidence
        )

    def record_gates(
        self,
        run_id: str,
        attempt: int,
        results: Mapping[str, list[dict[str, Any]]],
        *,
        passed_status: RunStatus,
        evidence: Mapping[str, str] | None = None,
    ) -> Run:
        """Store the issues of gates that ran together; a gate without issues passed.

        The results move the run only if no newer version was saved. ``evidence`` holds the
        hashes of what the results are about.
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
            if evidence is not None:
                db.execute(
                    "INSERT INTO evidence (run_id, attempt, hashes) VALUES (?, ?, ?)",
                    (run_id, attempt, _canonical(evidence)),
                )
            _move(db, run_id, attempt, status)
            return _load(db, run_id)

    def request_approval(self, run_id: str, attempt: int, evidence: Mapping[str, str]) -> Run:
        """Put a version up for a human decision. Asking again changes nothing."""
        with self._transaction() as db:
            run = _load(db, run_id)
            if run.current.number != attempt:
                raise NotPending
            last = run.approval
            same = last is not None and last.attempt == attempt and last.evidence == evidence
            if same and last.state is ApprovalState.REJECTED:
                raise NotPending
            if same and last.state is ApprovalState.APPROVED:
                _move(db, run_id, attempt, RunStatus.APPROVED)
                return _load(db, run_id)
            if not (same and last.state is ApprovalState.PENDING):
                _revoke(db, run_id)
                db.execute(
                    "INSERT INTO approvals (run_id, attempt, hashes, state, requested_at)"
                    " VALUES (?, ?, ?, ?, ?)",
                    (run_id, attempt, _canonical(evidence), ApprovalState.PENDING, _now()),
                )
            _move(db, run_id, attempt, RunStatus.PENDING_APPROVAL)
            return _load(db, run_id)

    def decide(
        self,
        run_id: str,
        attempt: int,
        evidence: Mapping[str, str],
        *,
        approved: bool,
        approver: str,
    ) -> None:
        """Store a human's decision and its audit record together."""
        state = ApprovalState.APPROVED if approved else ApprovalState.REJECTED
        with self._transaction() as db:
            run = _load(db, run_id)
            pending = run.approval
            if (
                run.current.number != attempt
                or not run.current.ready
                or pending is None
                or pending.state is not ApprovalState.PENDING
                or pending.evidence != evidence
            ):
                raise NotPending
            db.execute(
                "UPDATE approvals SET state = ?, approver = ?, decided_at = ?"
                " WHERE id = (SELECT max(id) FROM approvals WHERE run_id = ?)",
                (state, approver, _now(), run_id),
            )
            _move(db, run_id, attempt, RunStatus.APPROVED if approved else RunStatus.REJECTED)
            _audit(db, "approve", {"run_id": run_id}, state, run_id=run_id, approver=approver)

    def revoke(self, run_id: str) -> None:
        """Withdraw an open request or an approval, if there is one."""
        with self._transaction() as db:
            if _revoke(db, run_id):
                _move(db, run_id, _load(db, run_id).current.number, RunStatus.REJECTED)

    def publish(
        self,
        run_id: str,
        attempt: int,
        evidence: Mapping[str, str],
        place: Callable[[int], int],
    ) -> Run:
        """Publish an approved version. An approval is good for one publication.

        ``place`` gets the last version of the dataset, puts the files there and returns the
        new version. If it raises, nothing is recorded.
        """
        with self._transaction() as db:
            run = _load(db, run_id)
            approval = run.approval
            if (
                run.status is RunStatus.PUBLISHED
                or run.current.number != attempt
                or not run.current.ready
                or approval is None
                or approval.state is not ApprovalState.APPROVED
                or approval.attempt != attempt
                or approval.evidence != evidence
            ):
                raise NotApproved
            last = db.execute(
                "SELECT coalesce(max(version), 0) FROM versions WHERE name = ?", (run.name,)
            ).fetchone()[0]
            db.execute(
                "INSERT INTO versions VALUES"
                " (?, ?, ?, (SELECT max(id) FROM approvals WHERE run_id = ?), ?)",
                (run.name, place(last), run_id, run_id, _now()),
            )
            _move(db, run_id, attempt, RunStatus.PUBLISHED)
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
        with self._transaction() as db:
            _audit(db, tool, arguments, result, run_id=run_id, approver=approver)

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


def _canonical(value: Mapping[str, Any]) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), default=str)


def _audit(
    db: sqlite3.Connection,
    tool: str,
    arguments: Mapping[str, Any],
    result: str,
    *,
    run_id: str | None,
    approver: str | None,
) -> None:
    digest = hashlib.sha256(_canonical(arguments).encode()).hexdigest()
    db.execute(
        "INSERT INTO audit_log (time, tool, run_id, arguments_sha256, result, approver)"
        " VALUES (?, ?, ?, ?, ?, ?)",
        (_now(), tool, run_id, digest, result, approver),
    )


def _move(db: sqlite3.Connection, run_id: str, attempt: int, status: RunStatus) -> None:
    """Change the status, unless a newer version was saved or the run is closed."""
    db.execute(
        "UPDATE runs SET status = ? WHERE id = ? AND attempt = ? AND status != ?",
        (status, run_id, attempt, RunStatus.PUBLISHED),
    )


def _revoke(db: sqlite3.Connection, run_id: str) -> bool:
    done = db.execute(
        "UPDATE approvals SET state = ? WHERE run_id = ? AND state IN (?, ?)"
        " AND id NOT IN (SELECT approval FROM versions)",
        (ApprovalState.REVOKED, run_id, ApprovalState.PENDING, ApprovalState.APPROVED),
    )
    return done.rowcount > 0


def _load(db: sqlite3.Connection, run_id: str) -> Run:
    run = db.execute("SELECT * FROM runs WHERE id = ?", (run_id,)).fetchone()
    if run is None:
        raise UnknownRun(run_id)
    gates: dict[int, list[GateRecord]] = {}
    for g in db.execute("SELECT * FROM gate_results WHERE run_id = ? ORDER BY id", (run_id,)):
        record = GateRecord(g["gate"], bool(g["passed"]), json.loads(g["issues"]), g["checked_at"])
        gates.setdefault(g["attempt"], []).append(record)
    hashes = {
        e["attempt"]: json.loads(e["hashes"])
        for e in db.execute("SELECT * FROM evidence WHERE run_id = ? ORDER BY id", (run_id,))
    }
    attempts = [
        Attempt(
            number=a["number"],
            code=a["code"],
            tests=a["tests"],
            saved_at=a["saved_at"],
            gates=gates.get(a["number"], []),
            evidence=hashes.get(a["number"]),
        )
        for a in db.execute("SELECT * FROM attempts WHERE run_id = ? ORDER BY number", (run_id,))
    ]
    last = db.execute(
        "SELECT * FROM approvals WHERE run_id = ? ORDER BY id DESC LIMIT 1", (run_id,)
    ).fetchone()
    version = db.execute("SELECT version FROM versions WHERE run_id = ?", (run_id,)).fetchone()
    return Run(
        id=run["id"],
        name=run["name"],
        status=RunStatus(run["status"]),
        created_at=run["created_at"],
        attempts=attempts,
        approval=last
        and Approval(
            attempt=last["attempt"],
            evidence=json.loads(last["hashes"]),
            state=ApprovalState(last["state"]),
            approver=last["approver"],
            requested_at=last["requested_at"],
            decided_at=last["decided_at"],
        ),
        version=version and version["version"],
    )


def _now() -> str:
    return datetime.now(UTC).isoformat(timespec="milliseconds")
