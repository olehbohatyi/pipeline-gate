"""Gate G1. The code under test is only ever parsed."""

from pathlib import Path

import pytest

from spark_gate_mcp.catalog import REPO_ROOT
from spark_gate_mcp.gates import check_static
from spark_gate_mcp.gates.static import MAX_ISSUES, MAX_MESSAGE_CHARS

GOOD = "def transform(inputs):\n    return inputs['a']\n"
TESTS = "from pipeline import transform\n\n\ndef test_it():\n    assert transform\n"


def rules(code: str, tests: str = TESTS) -> set[str]:
    return {i.rule for i in check_static(code, tests)}


def test_example_pipeline_passes() -> None:
    code = (REPO_ROOT / "src/spark_gate_mcp/examples/order_totals.py").read_text()
    assert check_static(code, TESTS) == []


def test_ordinary_code_passes() -> None:
    code = """
from __future__ import annotations

import re
from datetime import date
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, Window
from pyspark.sql.types import DecimalType

CODE = re.compile("x")


@F.udf("string")
def clean(value):
    return CODE.sub("", value)


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    w = Window.partitionBy("id").orderBy(F.col("read").desc())
    df = inputs["a"].withColumn("n", F.row_number().over(w)).filter(F.col("n") == 1)
    df = df.withColumn("v", F.lit(1).cast(DecimalType(18, 2))).filter(F.col("d") > date(2026, 1, 1))
    return reduce(lambda x, y: x.unionByName(y), [df, df]).select(clean("id"))
"""
    tests = (
        "import pytest\n" + TESTS + "\n\ndef test_raises():\n    with pytest.raises(KeyError):\n"
    )
    assert check_static(code, tests + "        transform({})\n") == []


@pytest.mark.parametrize(
    "line",
    [
        "import os",
        "import os.path as p",
        "import subprocess",
        "import json, socket",
        "from os import path",
        "from pathlib import Path",
        "from . import secrets",
        "import pyspark",
        "from pyspark.sql import SparkSession",
        "from pyspark.sql import SparkSession as DataFrame",
        "from pyspark.sql.functions import *",
        "from pyspark.sql.functions import sys",
        "import spark_gate_mcp",
        "import pytest",
        "import string",
    ],
)
@pytest.mark.parametrize("where", ["{}\n" + GOOD, "def transform(inputs):\n    {}\n    return 1\n"])
def test_forbidden_imports(line: str, where: str) -> None:
    assert "import" in rules(where.format(line))


@pytest.mark.parametrize(
    "expression",
    [
        "open('/etc/passwd')",
        "eval('1')",
        "exec('1')",
        "compile('1', 'f', 'eval')",
        "__import__('os')",
        "getattr(inputs, 'wri' + 'te')",
        "vars()",
        "[open][0]",  # not called by name
        "__builtins__",
        "inputs['a'].write.parquet('/x')",
        "inputs['a'].write",
        "inputs['a'].writeTo('x')",
        "inputs['a'].sparkSession.read.csv('/x')",
        "inputs['a'].sparkSession",
        "inputs['a'].rdd",
        "inputs['a']._jdf",
        "spark.read.csv('/x')",
        "().__class__.__base__.__subclasses__()",
        "re.enum.sys.modules",
        "re.enum.bltns.eval('1')",
        "typing.get_type_hints(inputs)",
        "re.string.Formatter()",
        "f.get_field('0.__init__.__globals__', [inputs], {})",
        "F.reflect(F.lit('java.lang.System'), F.lit('exit'))",
    ],
)
def test_forbidden_calls(expression: str) -> None:
    code = (
        "import re\nimport typing\n\nfrom pyspark.sql import functions as F\n\n\n"
        f"def transform(inputs):\n    x = {expression}\n    return x, re, typing, F\n"
    )
    assert "forbidden" in rules(code)


def test_match_cannot_read_a_forbidden_attribute() -> None:
    code = (
        "def transform(inputs):\n"
        "    match inputs['a']:\n"
        "        case object(write=w):\n"
        "            return w\n"
    )
    assert "forbidden" in rules(code)


def test_aliased_builtin_is_found_where_it_is_taken() -> None:
    [issue] = check_static("f = open\n" + GOOD, TESTS)
    assert (issue.file, issue.line, issue.rule) == ("pipeline.py", 1, "forbidden")
    assert "open" in issue.message


def test_pytest_cannot_import_a_module_by_name() -> None:
    [issue] = check_static(GOOD, 'import pytest\n\npytest.importorskip("os")\n' + TESTS)
    assert (issue.file, issue.rule) == ("test_pipeline.py", "forbidden")


def test_the_tests_file_is_checked_too() -> None:
    [issue] = check_static(GOOD, TESTS + "\n\nx = open('f')\n")
    assert issue.file == "test_pipeline.py"


@pytest.mark.parametrize(
    "code",
    [
        "x = 1\n",
        "transform = lambda inputs: inputs\n",
        "def transform():\n    return 1\n",
        "def transform(a, b):\n    return a, b\n",
        "def transform(a, *, b):\n    return a, b\n",
        "async def transform(inputs):\n    return inputs\n",
        "class A:\n    def transform(inputs):\n        return inputs\n",
    ],
)
def test_transform_signature(code: str) -> None:
    [issue] = check_static(code, TESTS)
    assert issue.rule == "structure"
    assert "transform(inputs: dict[str, DataFrame]) -> DataFrame" in issue.message


def test_optional_arguments_are_fine() -> None:
    assert rules("def transform(inputs, scale=2, *, x=1):\n    return inputs, scale, x\n") == set()


def test_tests_are_required() -> None:
    assert rules(GOOD, "x = 1\n") == {"structure"}


@pytest.mark.parametrize(
    "code", ["def transform(:\n", "x = '\x00'\n", "(" * 5000, "-" * 40_000 + "1"]
)
def test_unparsable_code_is_an_issue(code: str) -> None:
    [issue] = check_static(code, TESTS)
    assert issue.rule == "syntax"


@pytest.mark.parametrize("coding", ["utf-7", "latin-1", "no-such-codec"])
def test_other_encodings_are_refused(coding: str) -> None:
    # In UTF-7 the second line is not a comment: "+AAo-" is a line break.
    code = f"# coding: {coding}\n# +AAo-import os\n{GOOD}"
    [issue] = check_static(code, TESTS)
    assert issue.rule == "syntax"


def test_ruff_finds_errors_and_ignores_noqa_and_style() -> None:
    code = "def transform(inputs):\n    return  undefined_name  # noqa\n"
    [issue] = check_static(code, TESTS)
    assert (issue.rule, issue.line) == ("F821", 2)


def test_ruff_ignores_project_configuration(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "ruff.toml").write_text('lint.ignore = ["F"]\n')
    monkeypatch.chdir(tmp_path)
    assert rules("def transform(inputs):\n    return nope\n") == {"F821"}


def test_code_that_crashes_ruff_is_an_issue() -> None:
    [issue] = check_static(GOOD + "x = 1" + "+1" * 24_000 + "\n", TESTS)
    assert issue.rule == "syntax"


def test_nothing_is_executed(tmp_path: Path) -> None:
    marker = tmp_path / "ran"
    check_static(f"open({str(marker)!r}, 'w')\n" + GOOD, TESTS)
    assert not marker.exists()


def test_output_is_limited() -> None:
    code = GOOD + "".join(f"import {'x' * 1000}{i}\n" for i in range(100))
    issues = check_static(code, TESTS)
    assert len(issues) == MAX_ISSUES
    assert all(len(i.message) <= MAX_MESSAGE_CHARS for i in issues)
