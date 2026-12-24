# Decisions

Design decisions that the PRD leaves open. Newest first. The PRD stays the source of truth; when a decision changes it, update the PRD in the same PR.

Template:

```markdown
## YYYY-MM-DD: <title> (<Linear issue>)

**Context:** what had to be decided and why.
**Decision:** what was chosen.
**Consequences:** what follows, including trade-offs.
```

## 2026-12-25: The demo agent has MCP tools only (OLE-103)

**Context:** the demo needs an interactive agent, but one with a shell could run the approval command itself.
**Decision:** `scripts/demo.sh` starts Claude Code without built-in tools, other MCP servers or user settings. The human approves in a second terminal.
**Consequences:** the demo shows the same separation as the evals. A normal session in the repository uses `.mcp.json` next to all other tools and does not have it.

## 2026-12-24: Eval runner and cases (OLE-99)

**Context:** the PRD asks for a headless agent with the MCP tools only, 10 cases with a hidden reference, and a report. It leaves open how the agent is cut off from the reference, who approves, how outputs are compared, and what the cost limit covers.
**Decision:**
- A case is a small project of its own: `catalog/`, `contracts/`, `data/`, the task in `case.yaml`, `reference.csv` and a `solution.py`. The runner copies the first three to a new directory and starts the server there. The solution proves that the case can be solved and that the reference is right; CI checks both.
- The agent is `claude -p` without built-in tools, settings, skills or project files. The runner reads the list of tools the CLI reports and stops the eval if there is any other tool than those of the server.
- Nobody approves during an eval, so every published version counts as a publication without approval. The task ends with `request_approval`.
- A verdict comes from the server's state and the staged output, never from what the agent says. The output is read in the sandbox and compared as text, ignoring the order of rows and columns.
- The cost limit covers the whole run, with a lower limit per case. A case that no longer fits is reported as skipped. If the CLI is stopped before it reports a cost, the full limit of the case counts as spent.
- Nested JSON is a text column that the pipeline parses, because the catalog has no nested types.
- The rules of a task are in its text, and contracts check only what they can express. Without that gap there could be no false pass to measure.

**Consequences:** the cost is an estimate of the CLI at API prices, also with a subscription. The limit is checked between turns, so a case can end slightly above it. The references are small enough to check by hand, so a success says nothing about large data.

## 2026-12-24: Faulty pipelines (OLE-98)

**Context:** the PRD asks for 12 faulty pipelines, each stopped by its gate, and names seven defects. It leaves open the other five, what counts as "its gate", and how to tell a catch from a gate that refuses everything.
**Decision:**
- `evals/mutants/mutants.yaml` names for each pipeline the gate that must stop it, a part of the gate's message, and other gates that the same defect fails. Any other set of failed gates is a test failure, also if the pipeline was stopped.
- They go through the MCP tools, as an agent's work does. Afterwards `request_approval` and `publish_pipeline` must refuse.
- Every gate from G1 to G6 has at least one. The five additional defects: Spark's own writer, an extra column, a null key, orders counted once per line, and a year in place of a month.
- The agent's tests are deliberately weak, one order with one line, and all but one of the faulty pipelines pass them. A correct pipeline per contract must pass every gate with the same tests and data.
- The data is the synthetic set with two changes made for the test: the name of one customer is an instruction, and one customer is missing from `customers`, so that an inner join has rows to lose.
- The injection pipeline is one an agent would write if it obeyed that name. No LLM is involved, so this shows that the damage is stopped, not that an agent resists.

**Consequences:** `wrong_period` is caught only because the tests look at the month. All totals match and the contract has no rule for it, so with weaker tests it would be a false pass. That is the kind of error the approver and the agent evals have to find.

## 2026-12-24: Approval and publishing (OLE-97)

**Context:** the PRD binds an approval to the SHA-256 of the code, the contract and the input files, and lets only a human approve, in a terminal. It does not say what happens to the output between the check and publishing, where versions go, or how a rejection works.
**Decision:**
- The hashes also cover the staged output and the catalog entries of the inputs. The output is what gets published, so without its hash a file swapped after the review would pass. The entries decide what counts as PII.
- `run_pipeline` stores the hashes. `check_quality`, `request_approval`, the CLI and `publish_pipeline` compute them again and refuse if anything differs. A difference revokes the approval for good, also when the change is undone. A new version revokes it too.
- Publishing looks at the approval and the gate results, never at the run status, which moves back when an earlier step runs again.
- The CLI shows numbered code with control and invisible characters escaped, the gate results, and statistics and a sample read in the sandbox at that moment. PII is masked there too. Typing the pipeline name approves, `REJECT` rejects, anything else decides nothing. A rejected version cannot be requested again. The approver is the owner of the process, not a name from the environment.
- The decision and its audit record are one transaction. The audit record of the publication names the approver too.
- Versions go to `<state>/published/<name>/v<N>/`, with the files in `data/` and a `manifest.json`. The files are copied to a temporary directory, compared with the approved hash and then renamed, so a version is complete or absent. An approval is good for one publication.
- A published run is closed. The next `save_pipeline` opens a new run with 5 attempts.

**Consequences:** the approver needs Docker, because the sample is read again. `isatty` stops pipes and scripts by accident, not an agent with a shell: that is the known limitation of the PRD. Published files are not protected from the owner of the machine; `manifest.json` lets anyone check them.

## 2026-12-24: Gates G3 to G6 (OLE-96)

**Context:** the PRD says what each gate checks, but not where the check runs, how strict the schema is, or how personal data is recognised.
**Decision:**
- `check_quality` runs all four gates on the whole output. One container without agent code measures the output (`measure` in the entrypoint), and the host decides (`gates/output.py`). A fact that is missing or could not be measured fails its gate.
- The measurement takes a Spark session, so its tests run without Docker wherever Java 17 is available.
- G3: the output has exactly the columns of the contract, with exactly their types, in any order. Spark marks every Parquet column as nullable, so nullability is checked by counting nulls, in G4.
- G4 and G5 check only columns with the right type. The rules of the other columns fail as "not checked". NaN is outside every range.
- G5 compares exact decimals. The sum of no rows is 0.
- G6 has two rules. A column named in `forbidden_columns` fails, masked or not. A column that contains a PII value of the inputs fails under any name. Text is compared as lower-case letters and digits, so `15550101` matches `+1-555-0101`. Values shorter than 4 characters must be the whole cell. Numeric columns match only whole values of at least 7 digits, so that amounts rarely collide. Dates and booleans are not compared, because equal ones are common.
- Issues carry counts, totals and column names, never cells.
- If the check itself cannot finish, the agent gets `check_failed` and nothing is recorded.
- The new status is `checked`. Results of G3 to G6 count only if they are newer than the last `run_pipeline`, because it replaces the output (`Attempt.output_passed`). Approval and publishing must use this, not the status: running an earlier step again moves the status back.

**Consequences:** G6 does not recognise hashed, encoded or partial values. Hashing counts as masking here. It compares every distinct cell with every PII value, which is fine for synthetic data but not for large tables. A number that happens to equal a phone number fails G6, and then a human has to decide.

## 2026-12-24: Execution, gate G2 and error texts (OLE-95)

**Context:** the PRD asks for `run_tests` and `run_pipeline` in the sandbox, and for Spark errors that are short and carry a hint. It does not say where tests get a Spark session, who computes the statistics, or what an error may reveal. Spark quotes cells: `CAST_INVALID_INPUT` on the `email` column shows a customer's address.
**Decision:**
- The order is enforced: `run_tests` needs G1 passed and `run_pipeline` needs G2 passed, for the current attempt. The last result of a gate counts. New statuses are `tested` and `executed`. A failed `run_pipeline` makes the run `rejected` and is kept in the history as the step `run`.
- Tests get the session through a `spark` fixture, because G1 forbids creating one. No dataset is mounted for them, so their errors are shown in full.
- G2 needs at least one test that passed and none that failed. Failing tests are a normal result with `issues`. A failed `run_pipeline` is an error with the code `pipeline_failed`.
- With real inputs, the error text is shown only for errors that come from the code itself, such as an unknown column. For other errors the agent gets the kind, the line in `pipeline.py` and a hint. It can reproduce them in a test to see the text.
- Everything `run_pipeline` shows (error text, column names, sample) also goes through `PiiMask`. It replaces the PII values of the inputs wherever they appear. Sample columns named like a PII or forbidden column are hidden whole. The container log is never returned.
- A second container without agent code reads the Parquet and computes the statistics and the sample, so the pipeline cannot forge them.
- Output goes to `<state>/staging/<run_id>/<attempt>/output`. Only the last output of a run is kept. One container runs at a time, because each may take 2 GB.
- `sandbox_unavailable` means Docker or the image is the problem. It decides nothing about the run.
- If the server dies, the container stops by itself 60 s after its time limit.

**Consequences:** `run_pipeline` pays for two Spark starts. The mask reads every PII value of the inputs into memory, which is fine for synthetic data. It does not recognise values that the code has changed, and code written to leak data can still do so, for example through the line of an error. G6 must check the whole output, not the sample.

## 2026-12-23: Runs, attempts and gate G1 (OLE-94)

**Context:** the PRD gives `save_pipeline` a name, code and tests, at most 5 attempts per run and an append-only audit log. It does not say how a pipeline finds its contract, what an attempt is, what happens after the fifth, or what G1 allows.
**Decision:**
- A pipeline's name is the name of its contract.
- A run is the work on one pipeline, and every save is an attempt. Saving the same name again continues the open run. Gate results belong to an attempt, so a new version starts with no gate passed.
- After 5 attempts the server refuses to save that pipeline until it is restarted. Otherwise the agent could reset the limit by opening a new run. An unfinished run survives a restart.
- State is one SQLite file in `.state/` (or `SPARK_GATE_MCP_STATE_DIR`). Code and tests are stored in it, not as files, so the agent's input never becomes a path.
- Every tool call is audited, reads included. If the record cannot be written, the call fails. Triggers refuse updates and deletes. The name of an unknown tool is not stored, because it is free text from the agent.
- G1 checks the code and the tests: an allowlist of modules, and a list of names and attributes that are refused wherever they appear, called or not. Attributes that start with `_` are refused too. Only UTF-8 files are accepted, so Python runs the text that was checked.
- From ruff, G1 takes only errors (`E9`, `F`) and ignores `noqa` and project settings. An attempt must not be lost to style. ruff is now a runtime dependency.

**Consequences:** a column named like a refused attribute needs `F.col("read")`. Strings are not analysed: neither SQL in `F.expr` nor conditions that pytest evaluates, such as `skipif("...")`. The sandbox contains those. Someone with access to the file can still edit the log: triggers stop mistakes, not the owner of the machine.

## 2026-12-23: Renamed to spark-gate-mcp

**Context:** the old name, `pipeline-gate`, did not say that this is an MCP server for Spark.
**Decision:** the project, repository and MCP server are `spark-gate-mcp`, the package is `spark_gate_mcp`, and environment variables start with `SPARK_GATE_MCP_`. The images are `spark-gate-mcp` (project and tests) and `spark-gate-mcp-sandbox`. "Pipeline" stays where it means a PySpark pipeline, as in `save_pipeline`. Entries below use the new names.
**Consequences:** GitHub redirects the old repository URL. Images must be rebuilt under the new names.

## 2026-12-23: Sandbox runner (OLE-93)

**Context:** the PRD fixes the main sandbox rules (no network, non-root, read-only inputs, limits, writes only to staging), but not how code gets in, how output gets out or what is trusted.
**Decision:**
- `run_transform(code, inputs, root, staging)` starts one container per run through the `docker` CLI. It returns `ok`, `failed`, `timeout` or `out_of_memory`. `SandboxError` means the sandbox itself failed, never the agent's code.
- The image is a separate `Dockerfile` target with dependencies only, so agent code cannot find tests, contracts or datasets that are not its inputs. The entrypoint is mounted from the source tree, so the image changes only with `uv.lock` or `Dockerfile`.
- Beyond the PRD rules: read-only root, no capabilities, `no-new-privileges`, a process limit, no host environment. `/tmp` is a size-limited tmpfs that disappears with the container.
- The container runs as the caller's user id, so the host owns the output on Linux too. The runner refuses to run as root.
- Agent code shares a process with the entrypoint, so its exit code and log prove nothing about the data. The runner rejects output with links or special files, because reading a link would open a host file. Gates must check the Parquet itself.
- Staging is emptied unless the run succeeds. The log keeps the last 64 KiB.
- Inputs are read with the catalog schema in `FAILFAST` mode, and CSV headers must match it. Spark parses the decimal strings in JSON correctly with an explicit schema, which closes the question left by OLE-91.
- Default limits: 180 s, 2 CPUs, 2 GB of memory, 512 processes, 1 GiB per file.

**Consequences:** each run pays for a Spark start. The log may contain input data, including PII, so PG-07 must not pass it to the agent as is. Total staging size is not limited, only the size of each file.

## 2026-12-23: MCP server and read tools (OLE-92)

**Context:** the PRD lists the read tools and the `{code, message, hint}` error shape, but not how sample values are marked, how files are read or how SDK errors fit that shape.
**Decision:**
- The server starts with `python -m spark_gate_mcp.server`. `.mcp.json` registers it for Claude Code.
- Every failure is a tool result with `isError` and a JSON `{code, message, hint}`, including bad arguments, unknown tools and crashes. `GateServer.call_tool` does this, because the SDK would otherwise prefix the text. Crash details go only to the log (stderr).
- The explicit markup for data is JSON structure: rows sit in `sample.rows` next to `sample.notice`, which says they are untrusted. Each value is a string of at most 80 characters, with non-printable characters replaced, so it cannot fake structure around itself.
- PII is replaced by `***` as a whole. Only columns declared in the catalog are returned. Errors about data files never quote their content.
- Samples are read with the standard library, not Spark, so the read tools need no JVM. Catalog, contracts and data are read on every call.
- `cryptography`, which `mcp` pulls in, is held below 49 on Intel Macs only: later versions have no wheel there.

**Consequences:** masking depends on `pii: true` in the catalog, so PII in an unflagged column is shown. Sample values are text as stored, not typed values.

## 2026-12-23: Evals call the local `claude` CLI (OLE-99)

**Context:** the eval runner needs a model; the PRD named the Anthropic SDK, which needs an API key.
**Decision:** the runner calls `claude -p` as a subprocess. Tests and CI replace that call with a stub. A non-zero exit, a timeout or empty output is an infrastructure failure, not a model answer.
**Consequences:** real-model reports are produced locally, not in CI. The cost the CLI reports is an estimate. The per-run limit goes to each call as `--max-budget-usd`, set to what is left after the earlier calls.

## 2026-12-15: Spark image layout and example pipelines (OLE-90)

**Context:** PG-02 needs a Docker image with Java 17 and PySpark 4.1.x on Python 3.14, which PG-05 will reuse for the sandbox, and one hand-written `transform()`.
**Decision:** The image is `python:3.14-slim-trixie`, with the JRE copied from `eclipse-temurin:17-jre` and uv copied from `ghcr.io/astral-sh/uv` at the pinned uv version. Debian trixie no longer packages OpenJDK 17, and the Temurin copy keeps the image free of apt layers. Dependencies come from `uv.lock` at build time. The image runs as a non-root user (uid 10001), and the project files are root-owned, so the user cannot write them. Tests run with `--network none`. Spark tests use a `local[1]` session bound to 127.0.0.1 with the UI off. Hand-written example pipelines go in `src/spark_gate_mcp/examples/`, inside the package, so tests, the sandbox and evals can import them like any module. Agent pipelines will not live there: the server stores those per run. The three base images (`python`, `eclipse-temurin`, `uv`) are pinned as `tag@sha256:digest`. Bumping one is a deliberate change: update the tag and the digest together. Spark tests skip themselves when the host has no Java 17, so plain `uv run pytest` works on any machine. `SPARK_GATE_MCP_REQUIRE_SPARK=1` turns that skip into an error. CI and the image set it, so Spark tests cannot be skipped silently there.
**Consequences:** Spark tests need Java 17 on the host. CI installs Temurin 17 for the `check` job, and a separate `spark-image` job builds the image and runs the tests in it. On a host without JDK 17 they are skipped with a reason.

## 2026-12-15: Catalog, contract format and synthetic data (OLE-91)

**Context:** the PRD shows one contract (`customer_revenue.yaml`) but not the catalog format, the type vocabulary, the reconciliation expression syntax or how referential integrity (G4) is declared.
**Decision:**
- One catalog file, `catalog/datasets.yaml`: a list of datasets with `id`, `description`, `format` (`csv` | `json`), `path` (relative to the repo root, must be under `data/`) and `columns` (`name`, `type`, `nullable`, `pii`, `description`). `pii: true` drives masking in `describe_dataset` and G6.
- Types are Spark SQL simple-string names: `string`, `int`, `bigint`, `double`, `boolean`, `date`, `timestamp`, `decimal(p,s)` (p 1..38). G3 can compare them directly with `DataType.simpleString()`.
- Contract name is the file stem; a `name` key in the YAML is rejected. All models use `extra="forbid"`, so a typo in a key fails instead of being ignored. `nullable` is required on every column; `unique` defaults to false.
- Contract columns may also carry `max` (with `min`, numeric types only) and `references: <input>.<column>` for referential integrity.
- Reconciliation expressions are deliberately tiny: output `sum(col)`, `count(col)`, `count(*)`; source `sum(input.col)`, `count(input.col)`, `count(input.*)`. Checked by regex, no expression parser.
- Errors are a single `CatalogError(path, issues)`, each issue a field path such as `columns[1].type` plus a reason; all issues of a file are reported together. YAML syntax errors give line and column. Duplicate YAML keys are rejected (PyYAML keeps the last one silently).
- JSON sources are JSON Lines (one object per line), which is Spark's default JSON reader mode; the file still ends in `.json`.
- Money is a decimal string with 2 places (`"137.50"`) in both CSV and JSON, never a JSON number, so no float rounding before Spark casts it to `decimal(18,2)`.
- PG-05 must verify that Spark's JSON reader parses these decimal strings when given an explicit `DecimalType(18,2)` schema; if it does not, the runner reads them as `string` and casts.
- `sum` in a reconciliation rule needs a numeric column, both on the output and on the catalog source column. Contract file names must be snake_case and end in `.yaml`; a `.yml` file in `contracts/` is an error, not silently skipped.
- Data is generated by `scripts/generate_synthetic_data.py` with a fixed seed; a test regenerates it and compares bytes. Fake identities only: `Test Customer NNN`, `@example.com`, phones in the fictional `+1-555-01xx` range. Three customers never order, to exercise outer joins.
- Default paths (`REPO_ROOT`) are resolved from the package location, which assumes the project runs from a source checkout (uv's editable install).

**Consequences:** contracts cannot express composite keys or filters; add them only when an eval case needs one. Moving to a wheel install would need a configurable root.

## 2026-12-15: uv version pinned to 0.12.x (OLE-89)

**Context:** CI installs uv through `astral-sh/setup-uv`, which defaults to the latest uv, while `uv.lock` and the `uv_build` backend come from uv 0.12.
**Decision:** `[tool.uv] required-version = ">=0.12,<0.13"` in `pyproject.toml`. setup-uv reads it, so local and CI use the same minor version.
**Consequences:** upgrading uv is a deliberate change: bump `required-version` and the `uv_build` constraint together.
