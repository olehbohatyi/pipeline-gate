"""Runs inside the sandbox container: load inputs, call ``transform``, write Parquet.

The runner mounts this file, so it must not import ``spark_gate_mcp``. It shares a process
with agent code, so nothing it reports can be trusted: the container is the boundary.
"""

import json
import os
import sys
import traceback
from importlib.util import module_from_spec, spec_from_file_location
from pathlib import Path

PIPELINE = Path("/job/pipeline.py")
JOB = Path("/job/job.json")
INPUTS = Path("/inputs")
OUTPUT = "/staging/output"


def load_pipeline():
    spec = spec_from_file_location("pipeline", PIPELINE)
    module = module_from_spec(spec)
    sys.modules["pipeline"] = module
    spec.loader.exec_module(module)
    if not callable(getattr(module, "transform", None)):
        raise TypeError("the pipeline must define transform(inputs)")
    return module


def main() -> None:
    job = json.loads(JOB.read_text(encoding="utf-8"))
    # A syntax error should not cost a Spark start. The import has to wait for Spark:
    # a decorator such as @udf("string") needs a session.
    compile(PIPELINE.read_bytes(), str(PIPELINE), "exec")

    from pyspark import cloudpickle
    from pyspark.sql import DataFrame, SparkSession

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

    inputs = {}
    for item in job["inputs"]:
        # FAILFAST: a value that does not fit its declared type is an error, not a null.
        reader = spark.read.schema(item["schema"]).option("mode", "FAILFAST")
        if item["format"] == "csv":
            # enforceSchema=false makes Spark compare the header with the schema.
            reader = reader.option("header", True).option("enforceSchema", False)
        path = str(INPUTS / item["file"])
        inputs[item["id"]] = reader.format(item["format"]).load(path)

    pipeline = load_pipeline()
    # Spark's Python workers cannot import the module, so UDFs carry their code with them.
    cloudpickle.register_pickle_by_value(pipeline)
    result = pipeline.transform(inputs)
    if not isinstance(result, DataFrame):
        raise TypeError(f"transform must return a DataFrame, got {type(result).__name__}")
    result.write.parquet(OUTPUT)
    spark.stop()


if __name__ == "__main__":
    # One stream, or Docker may deliver an error before the output that led to it.
    os.dup2(1, 2)
    try:
        main()
    except Exception:
        traceback.print_exc()
        sys.exit(1)
