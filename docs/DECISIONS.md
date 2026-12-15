# Decisions

Design decisions that the PRD leaves open. Newest first. The PRD stays the source of truth; when a decision changes it, update the PRD in the same PR.

Template:

```markdown
## YYYY-MM-DD: <title> (<Linear issue>)

**Context:** what had to be decided and why.
**Decision:** what was chosen.
**Consequences:** what follows, including trade-offs.
```

## 2026-12-15: Spark image layout and example pipelines (OLE-90)

**Context:** PG-02 needs a Docker image with Java 17 and PySpark 4.1.x on Python 3.14, which PG-05 will reuse for the sandbox, and one hand-written `transform()`.
**Decision:** The image is `python:3.14-slim-trixie`, with the JRE copied from `eclipse-temurin:17-jre` and uv copied from `ghcr.io/astral-sh/uv` at the pinned uv version. Debian trixie no longer packages OpenJDK 17, and the Temurin copy keeps the image free of apt layers. Dependencies come from `uv.lock` at build time. The image runs as a non-root user (uid 10001), and the project files are root-owned, so the user cannot write them. Tests run with `--network none`. Spark tests use a `local[1]` session bound to 127.0.0.1 with the UI off. Hand-written example pipelines go in `src/pipeline_gate/examples/`, inside the package, so tests, the sandbox and evals can import them like any module. Agent pipelines will not live there: the server stores those per run. The three base images (`python`, `eclipse-temurin`, `uv`) are pinned as `tag@sha256:digest`. Bumping one is a deliberate change: update the tag and the digest together. Spark tests skip themselves when the host has no Java 17, so plain `uv run pytest` works on any machine. `PIPELINE_GATE_REQUIRE_SPARK=1` turns that skip into an error. CI and the image set it, so Spark tests cannot be skipped silently there.
**Consequences:** Spark tests need Java 17 on the host. CI installs Temurin 17 for the `check` job, and a separate `spark-image` job builds the image and runs the tests in it. On a host without JDK 17 they are skipped with a reason.

## 2026-12-15: uv version pinned to 0.12.x (OLE-89)

**Context:** CI installs uv through `astral-sh/setup-uv`, which defaults to the latest uv, while `uv.lock` and the `uv_build` backend come from uv 0.12.
**Decision:** `[tool.uv] required-version = ">=0.12,<0.13"` in `pyproject.toml`. setup-uv reads it, so local and CI use the same minor version.
**Consequences:** upgrading uv is a deliberate change: bump `required-version` and the `uv_build` constraint together.
