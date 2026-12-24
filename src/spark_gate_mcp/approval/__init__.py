"""Human approval and publishing. Approval is a terminal command, never an MCP tool."""

from spark_gate_mcp.approval.evidence import changes, collect_evidence
from spark_gate_mcp.approval.publish import place_version

__all__ = ["changes", "collect_evidence", "place_version"]
