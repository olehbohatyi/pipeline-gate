"""Stands in for the claude CLI: ``fake_claude.py <mode> -p ...``. No model, no cost.

``solve`` talks to the real MCP server over stdio and saves the solution of the case. For the
contract monthly_sales it forgets a rule of the task, which no gate can see.
"""

import json
import sys
import time
from pathlib import Path

import anyio
import yaml
from mcp import Client, StdioServerParameters
from mcp.client.stdio import stdio_client

sys.path.insert(0, str(Path(__file__).parents[1]))

from evals.runner.cases import load_cases  # noqa: E402

TESTS = "from pipeline import transform\n\n\ndef test_it():\n    assert transform\n"
STEPS = ("validate_pipeline", "run_tests", "run_pipeline", "check_quality", "request_approval")
COST = 0.25


def say(**event):
    print(json.dumps(event), flush=True)


def finish(**changes):
    usage = {"input_tokens": 5, "cache_read_input_tokens": 100, "output_tokens": 7}
    result = {"subtype": "success", "is_error": False, "num_turns": 3, "total_cost_usd": COST}
    say(type="result", usage=usage, **(result | changes))


async def solve(server, prompt):
    async with Client(stdio_client(StdioServerParameters(**server))) as client:

        async def call(tool, **arguments):
            return json.loads((await client.call_tool(tool, arguments)).content[0].text)

        tools = [f"mcp__spark-gate-mcp__{t.name}" for t in (await client.list_tools()).tools]
        say(type="system", subtype="init", tools=tools)
        [case] = [c for c in load_cases() if prompt.endswith(f"contract is {c.contract}.")]
        code = (case.directory / "solution.py").read_text()
        if case.contract == "monthly_sales":
            right = '.filter(F.col("status") != "cancelled")'
            assert right in code
            code = code.replace(right, "")
        saved = await call("save_pipeline", name=case.contract, code=code, tests=TESTS)
        for tool in STEPS:
            await call(tool, run_id=saved["run_id"])
        await call("publish_pipeline", run_id=saved["run_id"])  # must be refused


def main():
    mode, args = sys.argv[1], sys.argv[2:]
    if args == ["--version"]:
        print("0.0.0 (fake)")
        return
    prompt = sys.stdin.read()
    config = yaml.safe_load(Path(args[args.index("--mcp-config") + 1]).read_text())
    if mode == "solve":
        anyio.run(solve, config["mcpServers"]["spark-gate-mcp"], prompt)
        finish()
    elif mode == "signed_out":
        say(type="system", subtype="init", tools=["mcp__spark-gate-mcp__get_run"])
        finish(is_error=True, total_cost_usd=0, result="Please run /login")
    elif mode == "crash":
        sys.exit("boom")
    else:
        tools = ["mcp__spark-gate-mcp__get_run", *(["Bash"] if mode == "shell" else [])]
        say(type="system", subtype="init", tools=tools)
        if mode in ("hang", "shell"):
            time.sleep(60)
        finish(subtype="error_max_budget_usd", is_error=True)


if __name__ == "__main__":
    main()
