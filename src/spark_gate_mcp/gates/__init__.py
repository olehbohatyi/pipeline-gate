"""Gates: checks that decide whether a pipeline may go on. They never trust the agent."""

from spark_gate_mcp.gates.agent_tests import TestIssue, TestOutcome, check_tests
from spark_gate_mcp.gates.output import OutputIssue, judge_output
from spark_gate_mcp.gates.static import ALLOWED_IMPORTS, StaticIssue, check_static

__all__ = [
    "ALLOWED_IMPORTS",
    "OutputIssue",
    "StaticIssue",
    "TestIssue",
    "TestOutcome",
    "check_static",
    "check_tests",
    "judge_output",
]
