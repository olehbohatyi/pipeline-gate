"""G2: run the agent's own tests in the sandbox.

A pass proves little, because the agent wrote both sides. It is still worth running: most
mistakes show up here on small fixtures, with full error texts, before real data is read.
"""

from __future__ import annotations

from typing import NamedTuple

from pydantic import BaseModel

from spark_gate_mcp.catalog.sample import safe_text
from spark_gate_mcp.sandbox import Limits, run_tests
from spark_gate_mcp.sandbox.explain import explain, explain_error


class TestIssue(BaseModel):
    __test__ = False  # not a test class for pytest

    test: str | None  # None when the tests could not run at all
    message: str
    hint: str


class TestOutcome(NamedTuple):
    passed: int
    failed: int
    skipped: int
    issues: list[TestIssue]  # empty when the gate passed


def check_tests(code: str, tests: str) -> TestOutcome:
    """Run the tests. The gate needs at least one that passed and none that failed."""
    limits = Limits()
    result, report = run_tests(code, tests, limits=limits)
    if report is None:
        why = explain(result, limits, mask=None)
        return TestOutcome(0, 0, 0, [TestIssue(test=None, **why._asdict())])
    issues = [
        TestIssue(test=safe_text(f.test), **explain_error(f.error, mask=None)._asdict())
        for f in report.failures
    ]
    if not issues and (report.failed or not report.passed):
        issues.append(
            TestIssue(
                test=None,
                message=f"No test passed ({report.skipped} skipped).",
                hint="Write at least one test that calls transform and is not skipped.",
            )
        )
    return TestOutcome(report.passed, report.failed, report.skipped, issues)
