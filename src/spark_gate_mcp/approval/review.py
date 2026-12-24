"""Show a run to a human and record the decision."""

from __future__ import annotations

import os
import pwd
import sys
from pathlib import Path

from spark_gate_mcp.approval.evidence import changes, collect_evidence
from spark_gate_mcp.catalog import CatalogError, load_catalog, load_contract
from spark_gate_mcp.catalog.sample import PiiMask, SampleError
from spark_gate_mcp.runs import ApprovalState, NotPending, Run, RunStore, UnknownRun, state_dir
from spark_gate_mcp.sandbox import SandboxError, profile_output
from spark_gate_mcp.sandbox.show import ShownOutput, show_output

REJECT = "REJECT"  # upper case, so it is never the name of a pipeline


class ReviewError(Exception):
    """The run cannot be approved. The text is for the human."""


def review(run_id: str, root: Path) -> bool:
    """Ask the person at the terminal about a run. Returns whether they approved it."""
    store = RunStore(state_dir(root))
    try:
        run = store.get(run_id)
    except UnknownRun as e:
        raise ReviewError(f"There is no run {_visible(run_id)}.") from e
    if not (sys.stdin.isatty() and sys.stdout.isatty()):
        store.audit("approve", {"run_id": run_id}, "not_interactive", run_id=run_id)
        raise ReviewError("Approval needs a person at an interactive terminal.")

    evidence, output = _check(store, run, root)
    _print_run(run, output)
    try:
        answer = input(f"\nType {run.name} to approve, {REJECT} to reject, or Enter to leave: ")
    except EOFError, KeyboardInterrupt:
        answer = ""
    answer = answer.strip()
    if answer not in (run.name, REJECT):
        store.audit("approve", {"run_id": run_id}, "cancelled", run_id=run_id)
        print("\nNothing was decided.")
        return False

    approved = answer == run.name
    try:
        # The decision is about what was shown. Publishing compares the hashes again.
        store.decide(run_id, run.current.number, evidence, approved=approved, approver=_user_name())
    except NotPending as e:
        raise ReviewError("The run changed during the review. Nothing was decided.") from e
    print("Approved. The agent can publish it now." if approved else "Rejected.")
    return approved


def _check(store: RunStore, run: Run, root: Path) -> tuple[dict[str, str], ShownOutput]:
    """Make sure that what the human will see is what was checked and is up for approval."""
    approval = run.approval
    if approval is None or approval.state is not ApprovalState.PENDING:
        state = f" (its last request is {approval.state})" if approval else ""
        raise ReviewError(f"Run {run.id} is not waiting for approval{state}.")
    if not run.current.ready:
        raise ReviewError("Not every gate has passed. The agent has to run the checks again.")
    try:
        catalog = load_catalog(root / "catalog" / "datasets.yaml")
        path = root / "contracts" / f"{run.name}.yaml"
        contract = load_contract(path, catalog)
        inputs = [ds for name in contract.inputs if (ds := catalog.get(name))]
        output = store.staged_output(run)
        evidence = collect_evidence(run.current.code, path, inputs, root, output)
        mask = PiiMask(inputs, root)
    except (CatalogError, SampleError, OSError) as e:
        raise ReviewError(f"The run cannot be reviewed: {e}") from e
    if changed := changes(approval.evidence, evidence):
        store.revoke(run.id)
        raise ReviewError(
            f"Changed since the checks: {', '.join(changed)}. "
            "The request is revoked. The agent has to run the pipeline again."
        )
    print("Reading the output in the sandbox…", flush=True)
    try:
        result, profile = profile_output(output)
    except SandboxError as e:
        raise ReviewError(f"The sandbox could not read the output: {e}") from e
    if profile is None:
        raise ReviewError(f"The sandbox could not read the output ({result.status}).")
    hidden = mask.columns | set(contract.forbidden_columns)
    return evidence, show_output(profile, mask, hidden)


def _print_run(run: Run, output: ShownOutput) -> None:
    attempt = run.current
    print(f"\nPipeline {run.name}, {run.id}, attempt {attempt.number}\n\nCode:")
    # Numbered lines, so that code cannot pose as the text around it.
    for number, line in enumerate(attempt.code.split("\n"), 1):
        print(f"{number:5} | {_visible(line)}")

    print("\nGates:")
    last = {g.gate: g for g in attempt.gates if g.gate.startswith("G")}
    for gate, result in sorted(last.items()):
        print(f"  {gate}  {'passed' if result.passed else 'FAILED'}  {result.checked_at}")

    print(f"\nOutput: {output.statistics.row_count} rows")
    for column in output.statistics.columns:
        print(f"  {column.name} {column.type}: {column.nulls} nulls, {column.distinct} distinct")
    print("\nSample, personal data masked:")
    for number, row in enumerate(output.sample.rows, 1):
        print(f"  {number}. " + ", ".join(f"{k}={v}" for k, v in row.items()))


def _visible(text: str) -> str:
    """Show control and invisible characters as escapes: they could hide code from the reader."""
    return "".join(
        c if c.isprintable() else c.encode("unicode_escape").decode() for c in text.expandtabs(4)
    )


def _user_name() -> str:
    # Not getpass.getuser(): it believes environment variables.
    return pwd.getpwuid(os.getuid()).pw_name
