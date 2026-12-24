"""``uv run python -m evals.runner``: run the eval cases and write a report."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path

from evals.runner.agent import AgentError
from evals.runner.cases import dataset_hash, load_cases
from evals.runner.report import Report, write_report
from evals.runner.run import CONFIG, git_sha, load_config, now, run_cases
from spark_gate_mcp.catalog import REPO_ROOT
from spark_gate_mcp.sandbox import IMAGE

REPORTS = REPO_ROOT / "evals/reports"
WORK = REPO_ROOT / ".state/evals"


def main(argv: list[str] | None = None, claude: tuple[str, ...] = ("claude",)) -> int:
    cases = load_cases()
    parser = argparse.ArgumentParser(prog="python -m evals.runner", description=__doc__)
    parser.add_argument("--case", action="append", choices=[c.name for c in cases], metavar="NAME")
    parser.add_argument("--config", type=Path, default=CONFIG)
    parser.add_argument("--reports", type=Path, default=REPORTS)
    parser.add_argument("--work", type=Path, default=WORK, help="transcripts and run state")
    args = parser.parse_args(argv)
    config = load_config(args.config)
    started = now()

    def save(report: Report) -> None:
        path = write_report(report, args.reports)
        last = report.results[-1]
        print(f"{last.case}: {last.verdict}, {last.seconds:.0f} s -> {path}", flush=True)

    try:
        version = _output(*claude, "--version")
        _output("docker", "image", "inspect", "--format", "{{.Id}}", IMAGE)
        report = Report(
            started_at=started.isoformat(),
            model=config.model,
            git_sha=git_sha(),
            dataset_sha256=dataset_hash(),
            claude_version=version,
            cost_limit_usd=config.cost_limit_usd,
            case_cost_limit_usd=config.case_cost_limit_usd,
            cases_available=len(cases),
        )
        chosen = [c for c in cases if not args.case or c.name in args.case]
        work = args.work.absolute() / started.strftime("%Y%m%dT%H%M%S")
        run_cases(chosen, config, work, report, save, claude)
    except AgentError as e:
        print(f"Stopped: {e}", file=sys.stderr)
        return 1
    return 0


def _output(*command: str) -> str:
    """Check before the first dollar is spent that a program works."""
    try:
        done = subprocess.run(command, capture_output=True, text=True, timeout=60, check=False)
    except (OSError, subprocess.TimeoutExpired) as e:
        raise AgentError(f"cannot run {command[0]}: {e}") from e
    if done.returncode:
        raise AgentError(f"{' '.join(command)} failed: {done.stderr.strip()[-300:]}")
    return done.stdout.strip()


if __name__ == "__main__":
    sys.exit(main())
