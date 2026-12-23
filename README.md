# pipeline-gate

[![CI](https://github.com/olehbohatyi/pipeline-gate/actions/workflows/ci.yml/badge.svg)](https://github.com/olehbohatyi/pipeline-gate/actions/workflows/ci.yml)

An MCP server through which an AI agent builds PySpark pipelines. A pipeline is published only after
automated gates pass and a human approves it.

The agent decides what to write. The server decides what is allowed, and never calls an LLM itself.

> **Status: in development.** The catalog, contracts, Spark image and read-only MCP tools work today.
> The sandbox runner is in place but not yet exposed as a tool.
> Gates, approval and evals are next; see [Roadmap](#roadmap).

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
5. The agent publishes a new version. Any change to the code, contract or inputs revokes the approval.

## Gates

| Gate | Checks |
| --- | --- |
| G1 Static | ruff and an allowlist of imports and calls |
| G2 Tests | the agent's own tests, run in the sandbox |
| G3 Schema | columns, types and nullability match the contract |
| G4 Quality | not null, unique, ranges, referential integrity |
| G5 Reconciliation | sums and counts match the source |
| G6 Policy | no unmasked personal data in the output |

## Quick start

Requires [uv](https://docs.astral.sh/uv/) 0.12, which installs Python 3.14 if it is missing.

```bash
git clone https://github.com/olehbohatyi/pipeline-gate && cd pipeline-gate
uv sync --locked
uv run pytest
```

Spark tests need Java 17 and are skipped without it. To run everything in Docker instead:

```bash
docker build -t pipeline-gate-spark .
docker run --rm --network none pipeline-gate-spark
```

To use the server, open the folder in Claude Code: [.mcp.json](.mcp.json) registers it. Then ask, for
example, "Which datasets are available, and what does the customer_revenue contract require?"

| Tool | Returns |
| --- | --- |
| `list_datasets` | available datasets |
| `describe_dataset` | columns and up to 5 sample rows, personal data masked |
| `get_contract` | the output contract a pipeline must satisfy |

## Roadmap

- [x] Data catalog, contracts and synthetic ERP data
- [x] Spark image and a first PySpark job, tested in CI
- [x] MCP server with read tools
- [x] Docker sandbox for agent code
- [ ] Pipeline runs and gates G1–G6
- [ ] Human approval, versioned publishing, audit log
- [ ] Evals: 12 faulty pipelines and 10 agent tasks

## Stack

Python 3.14 · PySpark 4.1 · MCP SDK 2 · pydantic · Docker · pytest · ruff · uv · GitHub Actions

## Limitations

- All data is synthetic.
- Approval will be a local command, so an agent with shell access on the same machine could bypass it.
  The agent should have the MCP tools only; production use needs a separate service and identity.

## Documentation

- [Product requirements](docs/PRD.md)
- [Design decisions](docs/DECISIONS.md)
