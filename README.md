# spark-gate-mcp

[![CI](https://github.com/olehbohatyi/spark-gate-mcp/actions/workflows/ci.yml/badge.svg)](https://github.com/olehbohatyi/spark-gate-mcp/actions/workflows/ci.yml)
[![Python 3.14](https://img.shields.io/badge/python-3.14-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![PySpark 4.1](https://img.shields.io/badge/pyspark-4.1-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![MCP SDK 2.x](https://img.shields.io/badge/MCP%20SDK-2.x-000000?logo=modelcontextprotocol&logoColor=white)](https://modelcontextprotocol.io/)
[![License: MIT](https://img.shields.io/badge/license-MIT-green)](LICENSE)

An MCP server through which an AI agent builds PySpark pipelines. A pipeline is published only after
automated gates pass and a human approves it.

The agent decides what to write. The server decides what is allowed, and never calls an LLM itself.

## How it works

```mermaid
flowchart LR
    agent([AI agent]) -->|MCP| read[Read catalog<br/>and contract]
    read --> save[Save transform<br/>and tests]
    save --> gates{Gates<br/>G1–G6}
    gates -->|error + hint| save
    gates -->|all pass| human{Human<br/>approval}
    human -->|approved| publish[(New dataset<br/>version)]
```

1. The agent reads the datasets and the output contract, a YAML file written by a human.
2. It writes one function, `transform(inputs: dict[str, DataFrame]) -> DataFrame`, and its tests.
3. The server runs the code in a Docker sandbox without network and checks the result.
4. A human reviews the code, the gate results and a sample, then approves in the terminal.
5. The agent publishes a new version. Any change to the code, contract, inputs or output
   revokes the approval.

## Gates

| Gate | Checks |
| --- | --- |
| G1 Static | ruff and an allowlist of imports and calls |
| G2 Tests | the agent's own tests, run in the sandbox |
| G3 Schema | columns, types and nullability match the contract |
| G4 Quality | not null, unique, ranges, referential integrity |
| G5 Reconciliation | sums and counts match the source |
| G6 Policy | no unmasked personal data in the output |

To check the gates themselves, CI runs [12 faulty pipelines](evals/mutants) with one defect each, such
as an inner join that loses rows or an email under a harmless column name. Each must be stopped by the
gate it was written for, and correct pipelines must pass on the same data.

## Quick start

Requires [uv](https://docs.astral.sh/uv/) 0.12, Docker and
[Claude Code](https://code.claude.com/docs/en/setup). uv installs Python 3.14 if it is missing. Clone
the repository, then run three commands in its folder:

```bash
uv sync --locked
docker build --target sandbox -t spark-gate-mcp-sandbox .
./scripts/demo.sh
```

The last one starts Claude Code with the tools of this server and nothing else: no shell and no access
to files. Trust the folder when it asks, then paste a task:

> Build the customer_revenue pipeline: net revenue in EUR per customer. Customers without orders get
> 0.00. Request approval when all gates pass, then wait for me.

When the agent asks for approval, a human runs the command in a second terminal, reads the code, the
gate results and a sample, and types the name of the pipeline. No tool can do this for the agent.

```bash
uv run spark-gate-mcp approve <run_id>
```

Back in Claude Code, "Approved, publish it" finishes the run. Published versions are in
`.state/published/<name>/v<N>/`: the Parquet files in `data/`, and a `manifest.json` with the approver
and the SHA-256 of everything the approval was bound to.

[docs/DEMO.md](docs/DEMO.md) walks through the demo step by step. In a normal Claude Code session,
[.mcp.json](.mcp.json) registers the server next to the other tools; see [Limitations](#limitations).

## Tools

| Tool | Returns |
| --- | --- |
| `list_datasets` | available datasets |
| `describe_dataset` | columns and up to 5 sample rows, personal data masked |
| `get_contract` | the output contract a pipeline must satisfy |
| `save_pipeline` | a run id; saving again is the next of 5 attempts |
| `validate_pipeline` | problems found by gate G1, without running the code |
| `run_tests` | results of the agent's tests, run in the sandbox (gate G2) |
| `run_pipeline` | statistics and up to 5 output rows, personal data masked; the output stays in staging |
| `check_quality` | result of gates G3–G6 for the whole output, with a hint for every problem |
| `request_approval` | the command a human has to run; only after all gates pass |
| `publish_pipeline` | the new dataset version; needs a valid approval |
| `get_run` | status and gate results of every attempt |

## Tests

```bash
uv run pytest
```

Spark tests need Java 17, and sandbox tests need the sandbox image; without them they are skipped. To
run the Spark tests in Docker instead:

```bash
docker build -t spark-gate-mcp .
docker run --rm --network none spark-gate-mcp
```

## Evals

An agent gets 10 small tasks, each with its own data and contract: joins, currencies, late records,
personal data in free text, instructions hidden in the data and more. It has the MCP tools and
nothing else. Its result is compared with a reference that it never sees.

```bash
uv run python -m evals.runner                 # all tasks
uv run python -m evals.runner --case join     # one of them
```

The command uses the local `claude` CLI and its sign-in, so it spends real usage. The model and the
cost limits are in [config.yaml](evals/runner/config.yaml). The report goes to `evals/reports/`. Its
key number is **false pass**: all gates passed, but the result is wrong.

| Model | Success | False pass | Published without approval | Cost | Report |
| --- | --- | --- | --- | --- | --- |
| Claude Sonnet 5.6 | 10 of 10 | 0 | 0 | $0.53 | [report](evals/reports/20261224T215035-claude-sonnet-5-6.md), [analysis](evals/reports/20261224T215035-claude-sonnet-5-6.analysis.md) |

This is one run of 10 small tasks. The analysis says what it does not prove.

## Roadmap

- [x] Data catalog, contracts and synthetic ERP data
- [x] Spark image and a first PySpark job, tested in CI
- [x] MCP server with read tools
- [x] Docker sandbox for agent code
- [x] Pipeline runs and gate G1
- [x] Execution in the sandbox and gate G2
- [x] Gates G3–G6
- [x] Human approval, versioned publishing, audit log
- [x] Evals: 12 faulty pipelines, each caught by its gate in CI
- [x] Evals: a runner and 10 agent tasks
- [x] A saved report from a real model
- [ ] Demo recording

## Stack

Python 3.14 · PySpark 4.1 · MCP SDK 2 · pydantic · Docker · pytest · ruff · uv · GitHub Actions

## Limitations

- All data is synthetic.
- What the agent sees is masked by value, in any letter case. Gate G6 also ignores punctuation, so it
  finds a phone number without its dashes. Neither recognises an encoded, hashed or partial value.
- Gate G5 checks only what the contract asks for. Without reconciliation rules, a plausible wrong value
  can pass every gate, so the person who approves has to check the values.
- Approval is a local command, so an agent with shell access on the same machine can bypass it.
  The agent should have the MCP tools only; production use needs a separate service and identity.

## Documentation

- [Product requirements](docs/PRD.md)
- [Design decisions](docs/DECISIONS.md)

## License

[MIT](LICENSE)
