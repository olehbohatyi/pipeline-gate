"""Tool errors the agent can act on: ``{code, message, hint}``."""

from __future__ import annotations

from enum import StrEnum

from mcp.server.mcpserver.exceptions import ToolError
from pydantic import BaseModel


class ErrorCode(StrEnum):
    INVALID_ARGUMENTS = "invalid_arguments"
    UNKNOWN_TOOL = "unknown_tool"
    UNKNOWN_DATASET = "unknown_dataset"
    UNKNOWN_CONTRACT = "unknown_contract"
    UNKNOWN_RUN = "unknown_run"
    ATTEMPTS_EXHAUSTED = "attempts_exhausted"
    STEP_REQUIRED = "step_required"
    RUN_CLOSED = "run_closed"
    OUTPUT_STALE = "output_stale"
    APPROVAL_REQUIRED = "approval_required"
    PIPELINE_FAILED = "pipeline_failed"
    CHECK_FAILED = "check_failed"
    SANDBOX_UNAVAILABLE = "sandbox_unavailable"
    INVALID_CATALOG = "invalid_catalog"
    DATA_UNREADABLE = "data_unreadable"
    INTERNAL_ERROR = "internal_error"


class ErrorBody(BaseModel):
    code: ErrorCode
    message: str
    hint: str


class GateError(ToolError):
    """An expected failure of a tool."""

    def __init__(self, code: ErrorCode, message: str, hint: str) -> None:
        super().__init__(message)
        self.body = ErrorBody(code=code, message=message, hint=hint)
