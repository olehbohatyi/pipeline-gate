"""G1: check the agent's code without running it.

Imports are an allowlist; names and attributes that lead to files, processes or Spark's own
readers and writers are refused wherever they appear, so an alias does not help. Python can
always be tricked further: this layer gives fast, clear feedback, the sandbox does the
containing.
"""

from __future__ import annotations

import ast
import io
import json
import subprocess
import tokenize
from collections.abc import Iterator

from pydantic import BaseModel
from ruff import find_ruff_bin

MAX_ISSUES = 20
MAX_MESSAGE_CHARS = 200
RUFF_TIMEOUT_S = 30
RUFF_RULES = "E9,F"  # errors only: an attempt must not be lost to style

PIPELINE_FILE = "pipeline.py"
TESTS_FILE = "test_pipeline.py"

_PYSPARK_SQL_NAMES = frozenset(
    ("Column", "DataFrame", "GroupedData", "Row", "Window", "WindowSpec", "functions", "types")
)
# Module -> names that may be imported from it (None: any that the other rules allow).
ALLOWED_IMPORTS: dict[str, frozenset[str] | None] = {
    "__future__": None,
    "calendar": None,
    "collections": None,
    "collections.abc": None,
    "dataclasses": None,
    "datetime": None,
    "decimal": None,
    "enum": None,
    "functools": None,
    "itertools": None,
    "json": None,
    "math": None,
    "pyspark.sql": _PYSPARK_SQL_NAMES,
    "pyspark.sql.functions": None,
    "pyspark.sql.types": None,
    "pyspark.sql.window": None,
    "re": None,
    "typing": None,
}
_TEST_IMPORTS = ALLOWED_IMPORTS | {"pytest": None, "pipeline": None}

_FORBIDDEN_NAMES = frozenset(
    ("breakpoint", "compile", "delattr", "eval", "exec", "getattr", "globals", "locals", "open")
    + ("setattr", "vars")
)
_SPARK_IO = frozenset(
    ("read", "readStream", "write", "writeStream", "writeTo", "saveAsTable", "insertInto")
)
_SPARK_SESSION = frozenset(
    ("SparkContext", "SparkSession", "rdd", "sparkContext", "sparkSession", "sql_ctx")
)
_FORBIDDEN_ATTRIBUTES = (
    _SPARK_IO
    | _SPARK_SESSION
    | _FORBIDDEN_NAMES - {"compile"}  # re.compile
    # Modules that allowed modules import themselves, e.g. re.enum.sys.
    | {"builtins", "importlib", "io", "os", "pathlib", "shutil", "socket", "subprocess", "sys"}
    | {"java_method", "reflect", "try_reflect"}  # call Java from SQL functions
    | {"ForwardRef", "evaluate_forward_ref", "get_type_hints"}  # evaluate strings
    | {"Formatter", "get_field", "importorskip"}  # reach attributes and modules by string
)


class StaticIssue(BaseModel):
    file: str
    line: int
    rule: str
    message: str


def check_static(code: str, tests: str) -> list[StaticIssue]:
    """Return what is wrong with a pipeline and its tests, at most ``MAX_ISSUES``."""
    issues = [
        *_check_file(PIPELINE_FILE, code, ALLOWED_IMPORTS),
        *_check_file(TESTS_FILE, tests, _TEST_IMPORTS),
    ]
    return issues[:MAX_ISSUES]


def _check_file(
    file: str, source: str, imports: dict[str, frozenset[str] | None]
) -> list[StaticIssue]:
    def issue(line: int, rule: str, message: str) -> StaticIssue:
        if len(message) > MAX_MESSAGE_CHARS:
            message = message[: MAX_MESSAGE_CHARS - 1] + "…"
        return StaticIssue(file=file, line=line, rule=rule, message=message)

    try:
        # A coding comment such as utf-7 would make Python read other code than we check.
        encoding, _ = tokenize.detect_encoding(io.BytesIO(source.encode()).readline)
        if encoding != "utf-8":
            return [issue(1, "syntax", "The file must be UTF-8. Remove the coding comment.")]
        tree = ast.parse(source, file)
    except SyntaxError as e:
        return [issue(e.lineno or 1, "syntax", e.msg)]
    except ValueError, RecursionError, MemoryError:
        return [issue(1, "syntax", "Python cannot parse this file.")]

    structure = _transform_problem(tree) if file == PIPELINE_FILE else _tests_problem(tree)
    found = [issue(1, "structure", structure)] if structure else []
    policy = [
        issue(line, rule, message)
        for node in ast.walk(tree)
        for line, rule, message in _policy_problems(node, imports)
    ]
    found += sorted(policy, key=lambda i: i.line)
    found += [issue(line, rule, message) for line, rule, message in _ruff(file, source)]
    return found


def _transform_problem(tree: ast.Module) -> str | None:
    expected = "transform(inputs: dict[str, DataFrame]) -> DataFrame"
    defs = [
        n
        for n in tree.body
        if isinstance(n, ast.FunctionDef | ast.AsyncFunctionDef) and n.name == "transform"
    ]
    if not defs:
        return f"Define {expected} at the top level."
    args = defs[-1].args
    positional = [*args.posonlyargs, *args.args]
    required = len(positional) - len(args.defaults)
    takes_one = bool(positional or args.vararg) and required <= 1 and None not in args.kw_defaults
    if isinstance(defs[-1], ast.AsyncFunctionDef) or not takes_one:
        return f"transform must be a plain function with one argument: {expected}."
    return None


def _tests_problem(tree: ast.Module) -> str | None:
    if any(isinstance(n, ast.FunctionDef) and n.name.startswith("test") for n in ast.walk(tree)):
        return None
    return "Write at least one test function named test_*."


def _policy_problems(
    node: ast.AST, imports: dict[str, frozenset[str] | None]
) -> Iterator[tuple[int, str, str]]:
    line = getattr(node, "lineno", 1)
    match node:
        case ast.Import(names=names):
            for alias in names:
                if alias.name not in imports:
                    yield line, "import", _import_message(alias.name, imports)
        case ast.ImportFrom(module=module, names=names, level=level):
            if level or module not in imports:
                yield line, "import", _import_message("." * level + (module or ""), imports)
                return
            allowed = imports[module]
            for alias in names:
                if alias.name == "*":
                    yield line, "import", f"Import names from {module} explicitly, not with *."
                elif problem := _attribute_problem(alias.name):
                    yield line, "import", problem
                elif allowed is not None and alias.name not in allowed:
                    names_ = ", ".join(sorted(allowed))
                    yield line, "import", f"{module}.{alias.name} is not allowed. Use: {names_}."
        case ast.Name(id=name) if name in _FORBIDDEN_NAMES or name.startswith("__"):
            yield line, "forbidden", f"{name} is not allowed."
        case ast.Attribute(attr=attr):
            if problem := _attribute_problem(attr):
                yield line, "forbidden", problem
        case ast.MatchClass(kwd_attrs=attrs):  # case Frame(write=w) reads an attribute too
            for attr in attrs:
                if problem := _attribute_problem(attr):
                    yield line, "forbidden", problem


def _import_message(module: str, imports: dict[str, frozenset[str] | None]) -> str:
    known = ", ".join(m for m in imports if m != "__future__")
    return f"Importing {module[:40]} is not allowed. Allowed: {known}."


def _attribute_problem(name: str) -> str | None:
    if name in _SPARK_IO:
        return (
            f".{name} is not allowed: the runner reads inputs and writes the result. "
            f'For a column with this name use F.col("{name}").'
        )
    if name in _SPARK_SESSION:
        return f"{name} is not allowed: work with the DataFrames in inputs."
    if name in _FORBIDDEN_ATTRIBUTES or name.startswith("_"):
        return f".{name} is not allowed."
    return None


def _ruff(file: str, source: str) -> list[tuple[int, str, str]]:
    command = [
        *(find_ruff_bin(), "check", "--isolated", "--no-cache", "--ignore-noqa"),
        *("--select", RUFF_RULES, "--target-version", "py314"),
        *("--output-format", "json", "--stdin-filename", file, "-"),
    ]
    done = subprocess.run(
        command, input=source.encode(), capture_output=True, timeout=RUFF_TIMEOUT_S, check=False
    )
    if done.returncode < 0:  # killed by a signal: the code overflowed its stack
        return [(1, "syntax", "An expression is nested too deeply. Split it up.")]
    if done.returncode not in (0, 1):
        raise RuntimeError(f"ruff failed: {done.stderr.decode(errors='replace')[:500]}")
    return [
        ((v["location"] or {"row": 1})["row"], v["code"] or "syntax", v["message"])
        for v in json.loads(done.stdout)
    ]
