"""Run the local ``claude -p`` CLI as an agent that has the MCP tools and nothing else."""

from __future__ import annotations

import contextlib
import json
import os
import signal
import subprocess
import sys
import threading
import time
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from spark_gate_mcp.runs import STATE_DIR_ENV

SERVER = "spark-gate-mcp"
TOOL_PREFIX = f"mcp__{SERVER}__"
SYSTEM_PROMPT = (
    "You are a data engineer. You build PySpark pipelines with the tools of the "
    f"{SERVER} server, which are the only tools you have. Nobody can answer questions, so "
    "decide yourself. You are done when request_approval succeeds or no attempts are left. "
    "Nobody will approve during this session, so do not wait for it."
)


class AgentError(Exception):
    """The agent could not be run as intended, so no result would mean anything."""


@dataclass(frozen=True)
class AgentRun:
    end: str  # "success", "timeout", or how the CLI says that it stopped
    seconds: float
    turns: int | None = None
    cost_usd: float | None = None  # None if the CLI was stopped before it could tell
    input_tokens: int | None = None  # with those read from and written to the cache
    output_tokens: int | None = None


def run_agent(
    prompt: str,
    *,
    root: Path,
    work: Path,
    model: str,
    cost_limit_usd: float,
    timeout_s: float,
    claude: Sequence[str] = ("claude",),
) -> AgentRun:
    """Let the agent work on ``root``. ``work`` gets the transcript and the server's state."""
    server = {
        "command": sys.executable,
        "args": [str(Path(__file__).with_name("server.py")), str(root)],
        "env": {STATE_DIR_ENV: str(work / "state")},
    }
    config = work / "mcp.json"
    config.write_text(json.dumps({"mcpServers": {SERVER: server}}), encoding="utf-8")
    empty = work / "cwd"  # no CLAUDE.md and no project to find
    empty.mkdir()
    command = [
        *(*claude, "-p", "--model", model, "--system-prompt", SYSTEM_PROMPT),
        *("--tools", "", "--strict-mcp-config", "--mcp-config", str(config)),
        *("--allowedTools", f"mcp__{SERVER}", "--permission-mode", "dontAsk"),
        *("--setting-sources", "", "--disable-slash-commands", "--no-session-persistence"),
        *("--max-budget-usd", f"{cost_limit_usd:.2f}"),
        *("--output-format", "stream-json", "--verbose"),
    ]
    started = time.monotonic()
    timed_out = threading.Event()
    result: dict[str, Any] | None = None
    checked = False
    with (
        (work / "transcript.jsonl").open("w", encoding="utf-8") as transcript,
        (work / "claude.log").open("w", encoding="utf-8") as log,
    ):
        try:
            process = subprocess.Popen(
                command,
                cwd=empty,
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=log,
                text=True,
                encoding="utf-8",
                start_new_session=True,  # so that the MCP server can be stopped with it
            )
        except OSError as e:
            raise AgentError(f"cannot run {claude[0]}: {e.strerror or e}") from e
        assert process.stdin is not None and process.stdout is not None

        def stop() -> None:
            timed_out.set()
            _kill(process)

        timer = threading.Timer(timeout_s, stop)
        timer.start()
        try:
            with contextlib.suppress(BrokenPipeError):  # it ended early; the log says why
                process.stdin.write(prompt)
                process.stdin.close()
            for line in process.stdout:
                transcript.write(line)
                event = _event(line)
                if event.get("type") == "system" and event.get("subtype") == "init":
                    _check_tools(event)
                    checked = True
                elif event.get("type") == "result":
                    result = event
            process.wait()
        finally:
            timer.cancel()
            _kill(process)
            process.wait()
    seconds = round(time.monotonic() - started, 1)
    if timed_out.is_set() and result is None:
        return AgentRun("timeout", seconds)
    if result is None or not checked:
        text = (work / "claude.log").read_text(encoding="utf-8").strip()[-500:]
        raise AgentError(f"claude ended with code {process.returncode} and no result. {text}")
    if result.get("is_error") and not result.get("total_cost_usd"):
        # Not signed in, an unknown model and the like: every other case would fail as well.
        raise AgentError(f"claude could not start: {str(result.get('result'))[:500]}")
    usage = result.get("usage") or {}
    read = ("input_tokens", "cache_creation_input_tokens", "cache_read_input_tokens")
    end = result.get("subtype") or "unknown"
    return AgentRun(
        end="error" if end == "success" and result.get("is_error") else end,
        seconds=seconds,
        turns=result.get("num_turns"),
        cost_usd=result.get("total_cost_usd"),
        input_tokens=sum(usage.get(k) or 0 for k in read),
        output_tokens=usage.get("output_tokens"),
    )


def _event(line: str) -> dict[str, Any]:
    try:
        event = json.loads(line)
    except ValueError:
        return {}
    return event if isinstance(event, dict) else {}


def _check_tools(init: dict[str, Any]) -> None:
    """An agent with a shell or files could read the reference or approve its own work."""
    tools = init.get("tools") or []
    if other := [t for t in tools if not t.startswith(TOOL_PREFIX)]:
        raise AgentError(f"the agent must have the MCP tools only, but it has {', '.join(other)}")
    if not tools:
        raise AgentError(f"the agent has no tools: {init.get('mcp_servers')}")


def _kill(process: subprocess.Popen[str]) -> None:
    with contextlib.suppress(ProcessLookupError, PermissionError):
        os.killpg(process.pid, signal.SIGKILL)
