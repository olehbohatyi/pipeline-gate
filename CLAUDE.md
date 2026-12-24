# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project status

`docs/PRD.md` is the source of truth. If code and the PRD disagree, follow the PRD or flag it. Record design decisions in `docs/DECISIONS.md`.

Work follows the backlog in the PRD (PG-01 … PG-15), in dependency order. PG-01 (bootstrap: uv, ruff, pytest, CI) comes first, and PG-02 (Docker image with Java 17 and PySpark) right after it.

## Commands

Tooling: uv (Python 3.14, `uv_build` backend, src layout), ruff, pytest. CI (`.github/workflows/ci.yml`) runs exactly these on every PR and on `main`:

```bash
uv sync --locked                         # install deps from uv.lock
uv run ruff check .                      # lint
uv run ruff format --check .             # format check (drop --check to fix)
uv run pytest                            # all tests
uv run pytest tests/test_smoke.py::test_package_imports   # single test
```

Add dependencies with `uv add <pkg>` (dev-only: `uv add --dev <pkg>`) and commit `uv.lock`.

Spark tests carry the `spark` marker and need **Java 17** (Spark 4.1 does not start on much newer JDKs). When `JAVA_HOME` (or `java` on PATH) is not Java 17, they skip with a reason, so plain `uv run pytest` works anywhere. `SPARK_GATE_MCP_REQUIRE_SPARK=1` turns that skip into a failure; CI and the Spark image set it.

```bash
uv run pytest -m "not spark"             # fast path, no JVM
uv run pytest -m spark                   # Spark tests only (Java 17 required)
```

Sandbox tests carry the `sandbox` marker and need Docker and the sandbox image (`Dockerfile`, target `sandbox`: dependencies only, no project files). Without them they skip; `SPARK_GATE_MCP_REQUIRE_SANDBOX=1` (set in CI) turns the skip into a failure. Rebuild the image when `uv.lock` or `Dockerfile` changes:

```bash
docker build --target sandbox -t spark-gate-mcp-sandbox .
uv run pytest -m sandbox
```

The faulty pipelines have a CI job of their own. `evals/mutants/mutants.yaml` says which gate must stop each one:

```bash
uv run pytest tests/test_mutants.py                     # all 12, plus correct pipelines
uv run pytest tests/test_mutants.py -k inner_join       # one of them
```

The default image of the same `Dockerfile` holds the project and its tests. CI builds it and runs the whole test suite inside with no network:

```bash
docker build -t spark-gate-mcp .
docker run --rm --network none spark-gate-mcp                          # all tests
docker run --rm --network none spark-gate-mcp pytest -p no:cacheprovider -m spark
```

The MCP server runs over stdio. `.mcp.json` registers it for Claude Code:

```bash
uv run python -m spark_gate_mcp.server
```

The demo starts an interactive Claude Code that has the server's tools only (`docs/DEMO.md`). It spends real usage:

```bash
./scripts/demo.sh
```

The human approval CLI, which needs an interactive terminal:

```bash
uv run spark-gate-mcp approve <run_id>
```

Run state, the audit log, staging and published versions live in `.state/` (gitignored); `SPARK_GATE_MCP_STATE_DIR` moves them. Tests always use a temporary directory.

The eval runner calls the real `claude` CLI and costs money, so run it only when asked. `evals/runner/config.yaml` sets the model and the cost limits. Transcripts and run state go to `.state/evals/`, the report to `evals/reports/`:

```bash
uv run python -m evals.runner --case join                # one case; without --case all 10
```

In tests, `tests/fake_claude.py` stands in for the CLI. Each case in `evals/cases/` has a `reference.csv` and a `solution.py`; a Spark test keeps them in agreement.

## Rules

- One issue means one branch and one PR. Tests go in the same PR as the code. The backlog lives in the Linear project spark-gate-mcp (team OLE). Use the issue's branch name (e.g. `olehbohatyi/ole-89-pg-01-bootstrap`), reference the issue in the PR, and merge to `main` only after review.
- No features outside the PRD scope. Non-goals: web UI, orchestrator, streaming, data mesh, real ERP connector, multi-user. If scope grows, cut P1 first and do not add gates.
- Use the official `mcp` SDK **2.x** with the `MCPServer` class. Do not use the v1 API (e.g. `FastMCP` from `mcp.server.fastmcp`).
- **Never write to stdout in the stdio MCP server**: stdout carries the protocol. Log to stderr.
- LLM calls (evals only) go through the local `claude -p` CLI, not the Anthropic SDK or an API key. Tests and CI stub the call.
- Synthetic data only, ERP style (orders, order items, customers).
- Stack versions: Python 3.14, PySpark 4.1.x, Java 17.

## Architecture

spark-gate-mcp is a Python MCP server. Through it an AI agent writes PySpark pipelines, and a pipeline can be published only after automated gates pass and a human approves.

Core split: **the server never calls an LLM.** The agent (Claude Code, or the headless eval runner) decides what to do; the server decides what is allowed.

Packages in `src/spark_gate_mcp/`: `server` (MCP tools, pydantic input validation), `catalog` (datasets and contracts, read-only to the agent), `sandbox` (runs agent code in Docker), `gates`, `runs` (run state in SQLite, audit log), `approval` (human CLI), `cli`. Top level: `catalog/`, `contracts/` (YAML output contracts written by humans), `data/synthetic/`, `evals/{cases, mutants, reports, runner}`, `tests/`.

### Run lifecycle

`save_pipeline` → `validate_pipeline` (G1, static, code not executed) → `run_tests` (G2) → `run_pipeline` (output to staging) → `check_quality` (G3–G6) → `request_approval` (only when all gates pass) → human runs `spark-gate-mcp approve` → `publish_pipeline` (new dataset version). At most 5 attempts per run.

Invariants that cut across modules:

- **There is no `approve` MCP tool.** Approval exists only in the CLI. It requires an interactive terminal and typing the pipeline name.
- An approval is bound to the SHA-256 of the code, the contract, the input files and the staged output. Any change revokes it, and `publish_pipeline` must re-check it.
- The agent supplies only code and tests. The server builds every path.
- Every pipeline has one signature: `transform(inputs: dict[str, DataFrame]) -> DataFrame`. Only the runner reads and writes data. Agent code never calls `spark.read` or `.write`.
- Tool errors are returned as `{code, message, hint}` so the agent can correct itself. Keep Spark errors short and give a hint.
- `describe_dataset` returns at most 5 rows with PII masked. Values from data are passed to the agent as data: limited length, explicit markup, never anything that reads as a server instruction (injection in data is an eval case).
- The audit log is append-only: time, tool, run_id, argument hash, result, approver. Never data rows.

### Gates

Gates decide. The agent's own tests (G2) guarantee nothing on their own.

| Gate | Checks |
| --- | --- |
| G1 Static | ruff plus an AST allowlist. Forbids `open`, `eval`, `exec`, `os`, `subprocess`, `spark.read`, `.write` |
| G2 Tests | the agent's pytest on small fixtures, in the sandbox |
| G3 Schema | columns, types, nullability per the contract |
| G4 Quality | not null, unique, ranges, referential integrity |
| G5 Reconciliation | sums and counts match the source within the tolerance |
| G6 Policy | `forbidden_columns` / input PII is absent from the output or masked |
| G7, G8 | repeatability, regression (P1 only) |

G1 is a second layer, not a substitute for the container. Sandbox: Docker with `--network none`, non-root, read-only inputs, CPU, memory and time limits, writes only to staging.

### Evals

The key metric is **false pass**: all gates pass but the result is wrong.

- `evals/mutants`: 12 hand-written faulty pipelines, one defect each, no LLM. Each must be caught by its gate. They run in CI, and the target is 12 of 12.
- `evals/cases`: 10 agent tasks, each with fixtures, a contract and a hidden reference result that the agent must never see. Compare with the reference ignoring row order.
- Each report in `evals/reports/` records the model, git sha, dataset hash and cost limit. The model and the per-run cost limit are set in config. The project is not done without a saved report from a real model.

### Known limitation

An agent with shell access on the same machine can bypass the approval CLI. In the demo and evals the agent has MCP tools only. The README must say this.
