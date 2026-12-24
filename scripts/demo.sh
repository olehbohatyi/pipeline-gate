#!/bin/sh
# Start Claude Code with the tools of spark-gate-mcp and nothing else: no shell, no file access.
# Arguments go to claude, for example: scripts/demo.sh --model claude-sonnet-5-6
set -eu
cd "$(dirname "$0")/.."

if ! docker image inspect spark-gate-mcp-sandbox >/dev/null 2>&1; then
    echo "Docker is not running or the sandbox image is missing. Build it with:" >&2
    echo "  docker build --target sandbox -t spark-gate-mcp-sandbox ." >&2
    exit 1
fi

# --permission-mode stays last: the options before it take lists and would swallow a prompt.
exec claude --tools "" --strict-mcp-config --mcp-config .mcp.json \
    --allowedTools mcp__spark-gate-mcp --setting-sources "" \
    --permission-mode manual "$@"
