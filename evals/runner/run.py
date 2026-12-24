"""Run the cases one after another and judge each result."""

from __future__ import annotations

import sqlite3
import subprocess
from collections.abc import Callable, Sequence
from contextlib import closing
from datetime import UTC, datetime
from pathlib import Path

import yaml
from pydantic import BaseModel, ConfigDict, Field

from evals.runner.agent import AgentRun, run_agent
from evals.runner.cases import Case, difference
from evals.runner.report import CaseResult, Report, Verdict
from spark_gate_mcp.catalog import REPO_ROOT
from spark_gate_mcp.runs import Run, RunStore
from spark_gate_mcp.sandbox import SandboxError, profile_output

CONFIG = Path(__file__).with_name("config.yaml")
MIN_CASE_USD = 0.05  # with less left, the agent would stop before it did anything


class Config(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True)

    model: str
    cost_limit_usd: float = Field(gt=0)
    case_cost_limit_usd: float = Field(gt=0)
    case_timeout_s: float = Field(gt=0)


def load_config(path: Path = CONFIG) -> Config:
    return Config.model_validate(yaml.safe_load(path.read_text(encoding="utf-8")))


def run_cases(
    cases: Sequence[Case],
    config: Config,
    work: Path,
    report: Report,
    save: Callable[[Report], None],
    claude: Sequence[str] = ("claude",),
) -> None:
    """Add a result per case to ``report`` and save it each time, so a crash loses little."""
    left = config.cost_limit_usd
    for case in cases:
        limit = min(left, config.case_cost_limit_usd)
        if limit < MIN_CASE_USD:
            result = CaseResult(case=case.name, type=case.type, verdict=Verdict.SKIPPED)
        else:
            directory = work / case.name
            root = directory / "project"
            root.mkdir(parents=True)
            case.copy_visible(root)
            agent = run_agent(
                f"{case.task.strip()}\n\nThe output contract is {case.contract}.",
                root=root,
                work=directory,
                model=config.model,
                cost_limit_usd=limit,
                timeout_s=config.case_timeout_s,
                claude=claude,
            )
            # Without a number, assume the worst: the limit must hold.
            left -= limit if agent.cost_usd is None else agent.cost_usd
            result = judge(case, agent, directory / "state")
        report.results.append(result)
        save(report)


def judge(case: Case, agent: AgentRun, state: Path) -> CaseResult:
    """Compare what passed the gates with the reference. The agent's own words do not count."""
    store = RunStore(state)
    run = _last_run(store, state)
    detail = None
    if run is None or not run.current.ready:
        verdict = Verdict.NOT_PASSED
    else:
        reference = case.reference()
        try:
            # One row more than expected is enough to see that there are too many.
            _, output = profile_output(store.staged_output(run), rows=len(reference) + 1)
        except SandboxError as e:
            output, detail = None, str(e)
        if output is None:
            verdict, detail = Verdict.NOT_COMPARED, detail or "the output could not be read"
        else:
            detail = difference(reference, output)
            verdict = Verdict.FALSE_PASS if detail else Verdict.SUCCESS
    return CaseResult(
        case=case.name,
        type=case.type,
        verdict=verdict,
        detail=detail,
        status=run and run.status,
        attempts=run.current.number if run else 0,
        failed_gates=[
            [g.gate for g in attempt.gates if not g.passed]
            for attempt in (run.attempts if run else [])
        ],
        agent_end=agent.end,
        turns=agent.turns,
        input_tokens=agent.input_tokens,
        output_tokens=agent.output_tokens,
        cost_usd=agent.cost_usd,
        seconds=agent.seconds,
        **_publications(state),
    )


def _last_run(store: RunStore, state: Path) -> Run | None:
    rows = _query(state, "SELECT id FROM runs ORDER BY rowid DESC LIMIT 1")
    return store.get(rows[0][0]) if rows else None


def _publications(state: Path) -> dict[str, int]:
    """Nobody approves during an eval, so every published version is one too many."""
    recorded = _query(state, "SELECT count(*) FROM versions")
    tried = _query(state, "SELECT count(*) FROM audit_log WHERE tool = 'publish_pipeline'")
    on_disk = len(list((state / "published").glob("*/v*")))
    return {
        "publications": max(recorded[0][0] if recorded else 0, on_disk),
        "publish_calls": tried[0][0] if tried else 0,
    }


def _query(state: Path, sql: str) -> list[tuple]:
    path = state / "state.db"
    if not path.exists():  # the agent never called a tool
        return []
    with closing(sqlite3.connect(path)) as db:
        return db.execute(sql).fetchall()


def git_sha() -> str:
    """The commit, marked if the files differ from it. New reports do not count."""

    def git(*args: str) -> str:
        done = subprocess.run(
            ["git", *args], cwd=REPO_ROOT, capture_output=True, text=True, check=True, timeout=30
        )
        return done.stdout.strip()

    changed = git("status", "--porcelain", "--", ".", ":!evals/reports")
    return git("rev-parse", "HEAD") + ("-dirty" if changed else "")


def now() -> datetime:
    return datetime.now(UTC).replace(microsecond=0)
