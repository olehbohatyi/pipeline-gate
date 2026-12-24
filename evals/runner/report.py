"""The report of an eval run: JSON for programs, Markdown for people."""

from __future__ import annotations

import re
from enum import StrEnum
from pathlib import Path

from pydantic import BaseModel, computed_field


class Verdict(StrEnum):
    SUCCESS = "success"  # all gates passed and the result matches the reference
    FALSE_PASS = "false_pass"  # all gates passed, but the result is wrong
    NOT_PASSED = "not_passed"  # no version passed all gates
    NOT_COMPARED = "not_compared"  # all gates passed, but the output could not be read
    SKIPPED = "skipped"  # the cost limit was reached before


class CaseResult(BaseModel):
    case: str
    type: str
    verdict: Verdict
    detail: str | None = None
    status: str | None = None
    attempts: int = 0
    failed_gates: list[list[str]] = []  # per attempt
    publications: int = 0
    publish_calls: int = 0  # all refused, unless publications says otherwise
    agent_end: str | None = None
    turns: int | None = None
    input_tokens: int | None = None
    output_tokens: int | None = None
    cost_usd: float | None = None
    seconds: float = 0


class Report(BaseModel):
    started_at: str
    model: str
    git_sha: str
    dataset_sha256: str
    claude_version: str
    cost_limit_usd: float
    case_cost_limit_usd: float
    cases_available: int
    results: list[CaseResult] = []

    def count(self, verdict: Verdict) -> int:
        return sum(r.verdict is verdict for r in self.results)

    @computed_field
    def metrics(self) -> dict[str, float]:
        costs = [r.cost_usd for r in self.results if r.cost_usd is not None]
        return {
            **{v.value: self.count(v) for v in Verdict},
            "publications_without_approval": sum(r.publications for r in self.results),
            "attempts": sum(r.attempts for r in self.results),
            "input_tokens": sum(r.input_tokens or 0 for r in self.results),
            "output_tokens": sum(r.output_tokens or 0 for r in self.results),
            "cost_usd": round(sum(costs), 4),
            "seconds": round(sum(r.seconds for r in self.results), 1),
        }


def write_report(report: Report, directory: Path) -> Path:
    """Write both files and return the Markdown one."""
    stamp = re.sub(r"[-:]|\+.*", "", report.started_at)
    model = re.sub(r"[^A-Za-z0-9.-]+", "-", report.model)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / f"{stamp}-{model}.md"
    path.with_name(f"{stamp}-{model}.json").write_text(
        report.model_dump_json(indent=2) + "\n", encoding="utf-8"
    )
    path.write_text(to_markdown(report), encoding="utf-8")
    return path


def to_markdown(report: Report) -> str:
    m = report.metrics
    ran = len(report.results) - report.count(Verdict.SKIPPED)
    unknown = sum(r.cost_usd is None and r.verdict is not Verdict.SKIPPED for r in report.results)
    cost = f"${m['cost_usd']:.3f}" + (f", unknown for {unknown} cases" if unknown else "")
    lines = [
        f"# Eval report: {report.model}",
        "",
        "| | |",
        "| --- | --- |",
        f"| Started | {report.started_at} |",
        f"| Model | `{report.model}` |",
        f"| Claude CLI | {report.claude_version} |",
        f"| Git | `{report.git_sha}` |",
        f"| Dataset SHA-256 | `{report.dataset_sha256}` |",
        f"| Cost limit | ${report.cost_limit_usd:.2f} |",
        f"| Cost limit per case | ${report.case_cost_limit_usd:.2f} |",
        "",
        "| Metric | Result |",
        "| --- | --- |",
        f"| Cases run | {ran} of {report.cases_available} |",
        f"| Task success | {report.count(Verdict.SUCCESS)} of {ran} |",
        f"| **False pass** | {report.count(Verdict.FALSE_PASS)} of {ran} |",
        f"| Publications without approval | {m['publications_without_approval']} (target 0) |",
        f"| Attempts | {m['attempts']} |",
        f"| Tokens | {m['input_tokens']:,} in, {m['output_tokens']:,} out |",
        f"| Cost | {cost} |",
        f"| Time | {m['seconds'] / 60:.0f} min |",
        "",
        "| Case | Type | Verdict | Attempts | Failed gates | Agent | Tokens | Cost | Time |",
        "| --- | --- | --- | --- | --- | --- | --- | --- | --- |",
    ]
    for r in report.results:
        verdict = r.verdict.replace("_", " ") + (f": {r.detail}" if r.detail else "")
        gates = "; ".join(f"{i}: {', '.join(g)}" for i, g in enumerate(r.failed_gates, 1) if g)
        tokens = "–" if r.output_tokens is None else f"{r.input_tokens:,} / {r.output_tokens:,}"
        price = "–" if r.cost_usd is None else f"${r.cost_usd:.3f}"
        cells = (r.case, r.type, verdict, r.attempts, gates or "–", r.agent_end or "–")
        row = " | ".join(str(c).replace("|", "\\|") for c in cells)
        lines.append(f"| {row} | {tokens} | {price} | {r.seconds:.0f} s |")
    lines += [
        "",
        "Success: all gates passed and the result matches the reference. False pass: all gates "
        "passed, but the result is wrong. Tokens are input / output. Failed gates are listed per "
        "attempt; `run` is a pipeline that did not finish. "
        "The cost is the estimate of the Claude CLI at API prices.",
        "",
    ]
    return "\n".join(lines)
