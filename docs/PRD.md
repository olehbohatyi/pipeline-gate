# PRD: spark-gate-mcp

Dec 15, 2026 · @Oleh Bohatyi

## Overview

**spark-gate-mcp is a Python MCP server through which an AI agent builds PySpark pipelines. A pipeline can be published only after automated checks and human approval.**

**Technologies:** Python, PySpark, MCP, Docker, pydantic, SQLite, pytest, ruff, uv, GitHub Actions, `claude` CLI. All data is synthetic, in an ERP style.

## Use case and scope

A data engineer asks the agent: “Calculate monthly revenue per customer from the orders and the customer directory.”

1. The agent reads the catalog, the schemas and the output contract.
2. It writes a PySpark `transform()` and its own tests.
3. It runs the checks and fixes errors, with at most 5 attempts.
4. It requests approval.
5. A human reviews the code, the check results and a sample of the output, then approves or rejects.
6. The agent publishes a new dataset version.

### P0: core

- MCP server over stdio, usable from Claude Code.
- CSV and JSON sources, Parquet output.
- Data contracts, gates G1–G6, Docker sandbox.
- CLI approval, versioned publishing, audit log.
- 10 eval cases and 12 faulty pipelines, with a report from a real model.
- CI and a README with a demo.

### P1: next

- Postgres source over JDBC.
- Gates G7 (repeatability) and G8 (regression against the previous version).
- A skill with coding rules, and a comparison of runs with and without it.
- 5 additional eval cases.

### P2: later

- One real run of a published pipeline on AWS Glue.
- Streamable HTTP and per-user authorization.

### Non-goals

Web UI, orchestrator (Airflow), streaming, a full data mesh, a real ERP connector, multi-user support.

## Architecture and MCP tools

The server never calls an LLM. The agent (Claude Code, or a headless runner for evals) decides what to do, and the server decides what it is allowed to do.

*Diagram: Publishing happens only after checks and a human (run path from code to publication)*

| Component | Responsibility |
| --- | --- |
| `server` | MCP tools, input validation (pydantic) |
| `catalog` | Datasets and contracts; read-only for the agent |
| `sandbox` | Runs agent code in a container without network |
| `gates` | Checks that do not depend on the agent's tests |
| `runs` | Run state in SQLite, audit log |
| `approval` | CLI for a human, not an MCP tool |
| `evals` | Headless agent, cases, reports |

| Tool | Input → output | Constraint |
| --- | --- | --- |
| `list_datasets` | → id, description, format | Catalog only |
| `describe_dataset` | id → schema, up to 5 rows | PII masked |
| `get_contract` | name → output contract | Read-only |
| `save_pipeline` | name, code, tests → run\_id | Server builds the paths |
| `validate_pipeline` | run\_id → static errors | Code is not executed |
| `run_tests` | run\_id → pytest report | Sandbox |
| `run_pipeline` | run\_id → statistics, sample | Sandbox, output to staging |
| `check_quality` | run\_id → result per gate | All gates |
| `request_approval` | run\_id → pending status | Only after all gates pass |
| `get_run` | run\_id → state and history | Read-only |
| `publish_pipeline` | run\_id → dataset version | Requires a valid approval |

There is no `approve` tool in MCP. Errors are returned as `{code, message, hint}` so the agent can correct itself.

Every pipeline has one contract: `transform(inputs: dict[str, DataFrame]) -> DataFrame`. Only the runner reads and writes data.

## Quality gates, approval, security

Passing agent tests guarantee nothing. The decision is made by gates based on a contract that a human writes.

| Gate | What it checks | Priority |
| --- | --- | --- |
| G1 Static | ruff, AST: allowed imports and calls | P0 |
| G2 Tests | The agent's pytest on small fixtures | P0 |
| G3 Schema | Columns, types, nullability per contract | P0 |
| G4 Quality | not null, unique, ranges, referential integrity | P0 |
| G5 Reconciliation | Sums and counts match the source | P0 |
| G6 Policy | Input PII is absent from the output or masked | P0 |
| G7 Repeatability | Two runs give the same result | P1 |
| G8 Regression | Deviation from the previous version stays within a threshold | P1 |

```yaml
# contracts/customer_revenue.yaml
inputs: [sales_orders, order_items, customers]
columns:
  - {name: customer_id, type: string, nullable: false, unique: true}
  - {name: revenue_eur, type: "decimal(18,2)", nullable: false, min: 0}
reconciliation:
  - {output: "sum(revenue_eur)", source: "sum(order_items.net_value_eur)", tolerance: 0.01}
forbidden_columns: [email, phone]
```

### Approval

- A human runs `spark-gate-mcp approve <run_id>` and sees the code, the gate results and an output sample.
- Confirmation requires an interactive terminal and typing the pipeline name.
- An approval is bound to the SHA-256 of the code, the contract, the input files and the output. Any change revokes it.
- Known limitation, stated in the README: an agent with shell access on the same machine can bypass the CLI. In the demo and evals the agent has MCP tools only. Production use needs a separate service and identity.

### Security

- Sandbox: Docker, `--network none`, non-root, read-only inputs, CPU, memory and time limits.
- The AST check forbids `open`, `eval`, `exec`, `os`, `subprocess`, direct `spark.read` and `.write`. It is a second layer, not a replacement for the container.
- Values from data are passed to the agent as data: limited length, explicit markup, no server instructions inside.
- Append-only audit log: time, tool, run\_id, argument hash, result, approver. No data rows.

## Evals

The key metric is **false pass**: all gates pass, but the result is wrong.

**Two datasets:**

- **Faulty pipelines (12, no LLM).** Pre-written code with one defect each: rows lost in an inner join, duplicates after a join, float instead of decimal, email leak, file write, network call, injection in a field value. Each must be stopped by its gate. They run in CI.
- **Agent tasks (10, with LLM).** Description, input fixtures, contract and a hidden reference result. Types: join, aggregation, deduplication, currencies, nested JSON, late records, PII, injection in data.

| Metric | P0 target |
| --- | --- |
| Faulty pipelines caught | 12 of 12 |
| Publications without approval | 0 |
| Task success (gates pass and result matches the reference) | Measure, do not set in advance |
| False pass | Measure and analyze every case |
| Attempts, tokens, cost, time | Record per case |

Results are compared with the reference ignoring row order. The agent never sees the reference. Each report in `evals/reports/` records the model, git sha, dataset hash and cost limit of the run. **The project is not done without a saved report from a real model.**

## Tech stack

| Area | Choice |
| --- | --- |
| Processing | PySpark 4.1.x, Java 17 |
| Language | Python 3.14 |
| MCP | Official `mcp` SDK 2.x, `MCPServer` class |
| LLM for evals | Local `claude -p` CLI, model set in config; stubbed in CI |
| Tooling | uv, ruff, pytest, pydantic, Docker, GitHub Actions |
| State | SQLite |

```text
CLAUDE.md  README.md  docs/{PRD.md, DECISIONS.md}
src/spark_gate_mcp/{server, catalog, sandbox, gates, runs, approval, cli}
catalog/  contracts/  data/synthetic/
evals/{cases, mutants, reports, runner}
tests/
```

**Rules for CLAUDE.md:** the PRD is the source of truth; one issue means one branch and one PR; tests go in the same PR; no features outside the scope; do not use the MCP SDK v1 API; never write to stdout in the stdio server; synthetic data only.

## Backlog and acceptance criteria

Each item is one issue. The order follows the dependencies.

### M1. End-to-end path

1. **PG-01 Bootstrap** (P0). uv, ruff, pytest, CI, CLAUDE.md, PRD in the repo. *Done when:* CI is green on an empty test.
2. **PG-02 Spark image and first PySpark job** (P0, after 01). Docker with Java 17 and PySpark, one hand-written transform with a test. *Done when:* the test runs in the container and in CI.
3. **PG-03 Catalog, contracts, data** (P0, after 01). Synthetic orders, order items and customers (CSV, JSON), 3 contracts. *Done when:* invalid YAML produces a clear error.
4. **PG-04 MCP server, read tools** (P0, after 03). `list_datasets`, `describe_dataset`, `get_contract`. *Done when:* in-process tests pass, PII is masked, the server is visible in Claude Code.
5. **PG-05 Sandbox runner** (P0, after 02). *Done when:* tests prove there is no network, no writes outside staging, and the timeout works.

### M2. Protection

6. **PG-06 Runs and save/validate** (P0, after 04). States, G1, limit of 5 attempts. *Done when:* forbidden imports and calls are rejected.
7. **PG-07 Execution and tests** (P0, after 05, 06). `run_tests`, `run_pipeline`, G2. *Done when:* a Spark error is returned to the agent briefly and with a hint.
8. **PG-08 Gates G3–G6** (P0, after 07). *Done when:* every gate has a passing and a failing test.
9. **PG-09 Approval and publishing** (P0, after 08). CLI, hash, versions, audit. *Done when:* publishing is impossible without approval or after a code change.

### M3. Evidence

10. **PG-10 Faulty pipelines** (P0, after 08). *Done when:* 12 of 12 are caught in CI.
11. **PG-11 Eval runner and 10 cases** (P0, after 09). *Done when:* one command produces a report with metrics and cost.
12. **PG-12 Real model run** (P0, after 11). *Done when:* the report is in the repo and every failure is analyzed.
13. **PG-13 README and demo** (P0, after 12). Diagram, 3-command start, 2-minute recording, a “Limitations” section. *Done when:* a fresh clone runs.

### P1

14. **PG-14** A skill with coding rules and a comparison of runs.
15. **PG-15** G7, G8 and the Postgres source.

## Risks and open questions

| Risk | Mitigation |
| --- | --- |
| Scope grows too large | Cut P1 first; do not add gates |
| Docker, Java and Spark setup takes long | Do PG-02 right after bootstrap |
| Cost of model runs | Per-run limit in config |

**Open questions**

- [x] Is there an API key and a budget for model runs? No API key: runs use the local `claude` CLI.
- [x] Is `pipeline-gate` the final repository name? No: the project is now `spark-gate-mcp`.
