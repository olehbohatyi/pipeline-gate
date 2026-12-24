"""Gates: checks that decide whether a pipeline may go on. They never trust the agent."""

from spark_gate_mcp.gates.agent_tests import TestIssue, TestOutcome, check_tests
from spark_gate_mcp.gates.static import ALLOWED_IMPORTS, StaticIssue, check_static

__all__ = [
    "ALLOWED_IMPORTS",
    "StaticIssue",
    "TestIssue",
    "TestOutcome",
    "check_static",
    "check_tests",
]
