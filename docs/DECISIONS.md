# Decisions

Design decisions that the PRD leaves open. Newest first. The PRD stays the source of truth; when a decision changes it, update the PRD in the same PR.

Template:

```markdown
## YYYY-MM-DD: <title> (<Linear issue>)

**Context:** what had to be decided and why.
**Decision:** what was chosen.
**Consequences:** what follows, including trade-offs.
```

## 2026-12-15: uv version pinned to 0.12.x (OLE-89)

**Context:** CI installs uv through `astral-sh/setup-uv`, which defaults to the latest uv, while `uv.lock` and the `uv_build` backend come from uv 0.12.
**Decision:** `[tool.uv] required-version = ">=0.12,<0.13"` in `pyproject.toml`. setup-uv reads it, so local and CI use the same minor version.
**Consequences:** upgrading uv is a deliberate change: bump `required-version` and the `uv_build` constraint together.
