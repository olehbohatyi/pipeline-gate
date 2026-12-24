"""Runs inside the sandbox container, in one of three modes set by ``job.json``:

- ``transform``: load the inputs, call the pipeline's ``transform``, write Parquet;
- ``tests``: run the agent's pytest module and report the results;
- ``profile``: describe a finished output. No agent code runs in this mode.

The runner mounts this file, so it must not import ``spark_gate_mcp``. In the first two modes
it shares a process with agent code, so nothing it reports can be trusted: the container is
the boundary.
"""

import json
import os
import re
import sys
import traceback
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

import pytest

PIPELINE = Path("/job/pipeline.py")
TESTS = Path("/job/test_pipeline.py")
JOB = Path("/job/job.json")
INPUTS = Path("/inputs")
OUTPUT = "/staging/output"
REPORT = Path("/staging/report.json")
ERROR = Path("/staging/error.json")

MAX_TEXT_CHARS = 4000
MAX_FAILURES = 20
MAX_COLUMNS = 50
SAMPLE_ROWS = 5
MAX_SAMPLE_CHARS = 500
MAX_NAME_CHARS = 200

WORKER_ERROR = re.compile(r"^([A-Za-z_][\w.]*)(?::[ \n]|$)", re.MULTILINE)
# Spark runs lazily, so an error may surface in the final write. Spark then names the call.
CALL_SITE = re.compile(r"was called from\n(/job/(?:test_)?pipeline\.py):(\d+)")
WORKER_LINE = re.compile(r'File "(/job/(?:test_)?pipeline\.py)", line (\d+)')


def start_spark(job):
    from pyspark.sql import SparkSession

    spark = (
        SparkSession.builder.master(f"local[{job['cores']}]")
        .appName("spark-gate-mcp-sandbox")
        .config("spark.driver.memory", f"{job['heap_mb']}m")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.shuffle.partitions", str(job["cores"]))
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def load_pipeline():
    from pyspark import cloudpickle

    spec = spec_from_file_location("pipeline", PIPELINE)
    module = module_from_spec(spec)
    sys.modules["pipeline"] = module
    spec.loader.exec_module(module)
    if not callable(getattr(module, "transform", None)):
        raise TypeError("the pipeline must define transform(inputs)")
    # Spark's Python workers cannot import the module, so UDFs carry their code with them.
    cloudpickle.register_pickle_by_value(module)
    return module


def describe(error):
    """What went wrong, for the host to turn into a message. May quote input data."""
    text = str(error)
    name = type(error).__name__
    condition = error.getCondition() if hasattr(error, "getCondition") else None
    file = line = None
    for frame, number in traceback.walk_tb(error.__traceback__):
        if frame.f_code.co_filename in (str(PIPELINE), str(TESTS)):
            file, line = frame.f_code.co_filename, number
    if file is None and (site := CALL_SITE.search(text)):
        file, line = site[1], int(site[2])
    if name == "PythonException":  # a UDF failed; its traceback is in the text
        frames = WORKER_LINE.findall(text)
        if frames:
            file, line = frames[-1][0], int(frames[-1][1])
        trace = text.rpartition("Traceback (most recent call last):")[2]
        found = WORKER_ERROR.search(trace)
        if found:
            name, text, condition = found[1], trace[found.start() :], None
            text = text.removeprefix(name).removeprefix(":").strip()
    elif isinstance(error, SyntaxError) and error.filename == str(PIPELINE):
        file, line = error.filename, error.lineno
    return {
        "type": name[:MAX_NAME_CHARS],
        "condition": condition,
        "text": text[:MAX_TEXT_CHARS],
        "file": Path(file).name if file else None,
        "line": line,
    }


def run_transform(job):
    from pyspark.sql import DataFrame

    spark = start_spark(job)
    inputs = {}
    for item in job["inputs"]:
        # FAILFAST: a value that does not fit its declared type is an error, not a null.
        reader = spark.read.schema(item["schema"]).option("mode", "FAILFAST")
        if item["format"] == "csv":
            # enforceSchema=false makes Spark compare the header with the schema.
            reader = reader.option("header", True).option("enforceSchema", False)
        path = str(INPUTS / item["file"])
        inputs[item["id"]] = reader.format(item["format"]).load(path)

    result = load_pipeline().transform(inputs)
    if not isinstance(result, DataFrame):
        raise TypeError(f"transform must return a DataFrame, got {type(result).__name__}")
    result.write.parquet(OUTPUT)
    spark.stop()


class TestReporter:
    """A pytest plugin: provides the ``spark`` fixture and collects the results."""

    __test__ = False

    def __init__(self, spark):
        self.passed = self.failed = self.skipped = 0
        self.failures = []
        self.session = spark

    @pytest.fixture(scope="session")
    def spark(self):
        return self.session

    def add_failure(self, test, error):
        self.failed += 1
        if len(self.failures) < MAX_FAILURES:
            self.failures.append({"test": test[:MAX_NAME_CHARS], "error": error})

    def pytest_collectreport(self, report):
        if report.failed:
            text = str(report.longrepr)
            lines = [x[1:].strip() for x in text.splitlines() if x.startswith("E ")]
            name, _, rest = (lines[-1] if lines else text).partition(": ")
            error = {
                "type": name[:MAX_NAME_CHARS],
                "text": rest[:MAX_TEXT_CHARS],
            }
            self.add_failure("(import)", error)

    def pytest_collection_modifyitems(self, items):
        from pyspark import cloudpickle

        for module in {item.module for item in items}:
            sys.modules.setdefault(module.__name__, module)
            cloudpickle.register_pickle_by_value(module)

    @pytest.hookimpl(wrapper=True)
    def pytest_runtest_makereport(self, item, call):
        report = yield
        if report.failed:
            error = call.excinfo and call.excinfo.value
            if error is None:  # e.g. a strict xfail that passed
                error = AssertionError(str(report.longrepr))
            self.add_failure(item.name, describe(error))
        elif report.skipped:
            self.skipped += 1
        elif report.when == "call":
            self.passed += 1
        return report


def run_tests(job):
    spark = start_spark(job)
    load_pipeline()
    reporter = TestReporter(spark)
    options = ["-p", "no:cacheprovider", "--noconftest", "-c", "/dev/null", "--rootdir", "/job"]
    code = pytest.main([*options, "--import-mode=importlib", "-q", str(TESTS)], [reporter])
    if code not in (0, 1, 2, 5):  # passed, failed, interrupted by an import error, no tests
        raise RuntimeError(f"pytest ended with {code!r}")
    report = {n: getattr(reporter, n) for n in ("passed", "failed", "skipped", "failures")}
    REPORT.write_text(json.dumps(report), encoding="utf-8")
    spark.stop()


def run_profile(job):
    from pyspark.sql import functions as F

    spark = start_spark(job)
    table = spark.read.parquet("/output")
    fields = table.schema.fields[:MAX_COLUMNS]
    # Agent code picked the names, so address the columns by position.
    names = [f"c{i}" for i in range(len(table.columns))]
    table = table.toDF(*names)
    texts = [F.col(n).cast("string") for n in names[: len(fields)]]
    counts = table.agg(
        F.count(F.lit(1)),
        *(F.count(F.when(F.col(n).isNull(), 1)) for n in names[: len(fields)]),
        *(F.count_distinct(t) for t in texts),
    ).first()
    nulls, distinct = counts[1 : 1 + len(fields)], counts[1 + len(fields) :]
    rows = table.select(*(F.substring(t, 1, MAX_SAMPLE_CHARS) for t in texts)).limit(SAMPLE_ROWS)
    report = {
        "row_count": counts[0],
        "column_count": len(names),
        "columns": [
            {
                "name": f.name[:MAX_NAME_CHARS],
                "type": f.dataType.simpleString()[:MAX_NAME_CHARS],
                "nulls": n,
                "distinct": d,
            }
            for f, n, d in zip(fields, nulls, distinct, strict=True)
        ],
        "rows": [list(row) for row in rows.collect()],
    }
    REPORT.write_text(json.dumps(report), encoding="utf-8")
    spark.stop()


def main() -> None:
    job = json.loads(JOB.read_text(encoding="utf-8"))
    if job["mode"] == "profile":
        run_profile(job)
        return
    # A syntax error should not cost a Spark start. The import has to wait for Spark:
    # a decorator such as @udf("string") needs a session.
    compile(PIPELINE.read_bytes(), str(PIPELINE), "exec")
    if job["mode"] == "tests":
        run_tests(job)
    else:
        run_transform(job)


if __name__ == "__main__":
    # One stream, or Docker may deliver an error before the output that led to it.
    os.dup2(1, 2)
    try:
        main()
    except Exception as e:
        traceback.print_exc()
        ERROR.write_text(json.dumps(describe(e)), encoding="utf-8")
        sys.exit(1)
