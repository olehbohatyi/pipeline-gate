"""The demo starts the agent with the tools of this server and nothing else."""

import os
import subprocess
from pathlib import Path

REPO = Path(__file__).parent.parent


def _command(directory: Path, name: str, body: str) -> None:
    path = directory / name
    path.write_text(f"#!/bin/sh\n{body}\n", encoding="utf-8")
    path.chmod(0o755)


def _demo(bin_dir: Path, *args: str) -> subprocess.CompletedProcess[str]:
    env = os.environ | {"PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}"}
    return subprocess.run(
        [REPO / "scripts" / "demo.sh", *args], env=env, capture_output=True, text=True, timeout=30
    )


def test_the_agent_gets_only_the_tools_of_the_server(tmp_path: Path) -> None:
    _command(tmp_path, "docker", "exit 0")
    _command(tmp_path, "claude", 'printf "%s\\n" "$@"')
    args = _demo(tmp_path, "a task").stdout.split("\n")[:-1]
    assert args[args.index("--tools") + 1] == ""  # no shell, no files
    assert "--strict-mcp-config" in args
    assert args[args.index("--mcp-config") + 1] == ".mcp.json"
    assert args[args.index("--allowedTools") + 1] == "mcp__spark-gate-mcp"
    assert args[args.index("--setting-sources") + 1] == ""
    # An option that takes a list must not come right before the prompt.
    assert args[-3:] == ["--permission-mode", "manual", "a task"]


def test_a_missing_sandbox_image_is_explained(tmp_path: Path) -> None:
    _command(tmp_path, "docker", "exit 1")
    _command(tmp_path, "claude", "echo started")
    result = _demo(tmp_path)
    assert result.returncode == 1
    assert "docker build --target sandbox" in result.stderr
    assert result.stdout == ""
