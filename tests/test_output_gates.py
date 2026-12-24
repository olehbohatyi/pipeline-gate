"""Gates G3 to G6: what is measured, and what the measurements mean."""

from decimal import Decimal
from typing import Any

import pytest
from pyspark.sql import DataFrame, SparkSession

from spark_gate_mcp.catalog import Contract
from spark_gate_mcp.gates import OutputIssue, judge_output
from spark_gate_mcp.sandbox import CodeError, ColumnFacts, OutputFacts
from spark_gate_mcp.sandbox.entrypoint import measure

CONTRACT = Contract.model_validate(
    {
        "name": "revenue",
        "inputs": ["customers", "items"],
        "columns": [
            {
                "name": "customer_id",
                "type": "string",
                "nullable": False,
                "unique": True,
                "references": "customers.customer_id",
            },
            {"name": "revenue", "type": "decimal(18,2)", "nullable": False, "min": 0, "max": 1000},
            {"name": "note", "type": "string", "nullable": True},
        ],
        "reconciliation": [
            {"output": "sum(revenue)", "source": "sum(items.net)", "tolerance": 0.01},
            {"output": "count(*)", "source": "count(customers.*)", "tolerance": 0},
        ],
        "forbidden_columns": ["email"],
    }
)
PII = {"customers": ["email", "phone"], "items": []}
SCHEMA = "customer_id string, revenue decimal(18,2), note string"
GOOD = [("C1", Decimal("10.50"), "ok"), ("C2", Decimal("0.00"), None)]


def judge(output: DataFrame, contract: Contract = CONTRACT) -> dict[str, list[OutputIssue]]:
    spark = output.sparkSession
    inputs = {
        "customers": spark.createDataFrame(
            [("C1", "Ann@example.com", "+1-555-0101"), ("C2", "bob@example.com", "12")],
            "customer_id string, email string, phone string",
        ),
        "items": spark.createDataFrame(
            [("C1", Decimal("10.00")), ("C1", Decimal("0.50"))],
            "customer_id string, net decimal(18,2)",
        ),
    }
    report = measure(output, inputs, contract.model_dump(mode="json"), PII)
    return judge_output(contract, OutputFacts.model_validate(report), str)


def failed(issues: dict[str, list[OutputIssue]]) -> dict[str, str]:
    return {g: " ".join(i.message for i in found) for g, found in issues.items() if found}


# --- Measured with Spark -------------------------------------------------------------


@pytest.mark.spark
def test_a_correct_output_passes_every_gate(spark: SparkSession) -> None:
    assert failed(judge(spark.createDataFrame(GOOD, SCHEMA))) == {}
    # The order of columns does not matter.
    swapped = spark.createDataFrame(GOOD, SCHEMA).select("note", "revenue", "customer_id")
    assert failed(judge(swapped)) == {}


@pytest.mark.spark
@pytest.mark.parametrize(
    ("change", "gate", "text"),
    [
        (["customer_id", "revenue"], "G3", "note (string) is missing"),
        (["*", "1 as extra"], "G3", "does not have: extra"),
        (["'x' as note", "*"], "G3", "does not have: note"),
        (["'x' as note", "*", "'bob@example.com' as z"], "G6", "Column z contains"),
        (["customer_id", "revenue", "note", "null as EMAIL"], "G6", "email is forbidden"),
        (["customer_id", "revenue", "'x ANN@EXAMPLE.COM' as note"], "G6", "customers.email"),
        (["customer_id", "revenue", "'1 555 0101 5' as note"], "G6", "customers.phone"),
        (["customer_id", "revenue", "'15550101' as note"], "G6", "customers.phone"),
        (["customer_id", "revenue", "'12' as note"], "G6", "customers.phone"),
    ],
)
def test_wrong_columns(spark: SparkSession, change: list[str], gate: str, text: str) -> None:
    found = failed(judge(spark.createDataFrame(GOOD, SCHEMA).selectExpr(*change)))
    assert text in found[gate]
    assert set(found) <= {"G3", gate}


@pytest.mark.spark
@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ([GOOD[0], (None, Decimal(0), None)], {"G4": "customer_id has 1 nulls"}),
        ([GOOD[0], ("C1", Decimal(0), None)], {"G4": "1 rows repeat"}),
        ([GOOD[0], ("C9", Decimal(0), None)], {"G4": "1 values that customers.customer_id"}),
        (
            [("C1", Decimal("11.50"), None), ("C2", Decimal("-1.00"), None)],
            {"G4": "1 values outside the contract's range (min 0, max 1000)"},
        ),
        ([("C1", Decimal("10.51"), None), GOOD[1]], {}),  # within the tolerance
        ([("C1", Decimal("10.52"), None), GOOD[1]], {"G5": "is 10.52, but sum(items.net)"}),
        ([GOOD[0]], {"G5": "count(*) is 1, but count(customers.*) is 2"}),
        ([], {"G5": "sum(revenue) is 0, but sum(items.net) is 10.50"}),
        ([("C1", Decimal("10.50"), "in 2012"), GOOD[1]], {}),  # "12" alone is a phone here
    ],
)
def test_wrong_rows(spark: SparkSession, rows: list, expected: dict[str, str]) -> None:
    found = failed(judge(spark.createDataFrame(rows, SCHEMA)))
    assert set(found) == set(expected)
    assert all(text in found[gate] for gate, text in expected.items())


@pytest.mark.spark
def test_a_wrong_type_fails_the_rules_that_need_it(spark: SparkSession) -> None:
    output = spark.createDataFrame(GOOD, SCHEMA).selectExpr(
        "customer_id", "double(revenue) as revenue", "note"
    )
    found = failed(judge(output))
    assert "revenue is double, the contract says decimal(18,2)" in found["G3"]
    assert "revenue was not checked" in found["G4"]
    assert "sum(revenue) was not checked" in found["G5"]
    assert "G6" not in found


@pytest.mark.spark
def test_nan_is_out_of_range(spark: SparkSession) -> None:
    contract = Contract.model_validate(
        {
            "name": "rates",
            "inputs": ["customers"],
            "columns": [{"name": "rate", "type": "double", "nullable": True, "min": 0}],
        }
    )
    output = spark.createDataFrame([(float("nan"),), (0.1,), (None,)], "rate double")
    assert "1 values outside" in failed(judge(output, contract))["G4"]


@pytest.mark.spark
@pytest.mark.parametrize("type_", ["bigint", "double", "decimal(18,2)"])
def test_a_phone_number_stored_as_a_number_is_found(spark: SparkSession, type_: str) -> None:
    def notes(value: str) -> DataFrame:
        return spark.createDataFrame(GOOD, SCHEMA).selectExpr(
            "customer_id", "revenue", f"cast({value} as {type_}) as note"
        )

    assert "customers.phone" in failed(judge(notes("15550101")))["G6"]
    assert "G6" not in failed(judge(notes("155501010")))
    assert "G6" not in failed(judge(notes("12")))


@pytest.mark.spark
def test_odd_column_names_and_nested_values(spark: SparkSession) -> None:
    output = spark.createDataFrame(GOOD, SCHEMA).selectExpr(
        "*", "1 as `a.b`", "array('ann@example.com') as `x``y`"
    )
    found = failed(judge(output))
    assert "a.b, x`y" in found["G3"]
    assert "Column x`y contains values of customers.email" in found["G6"]


# --- Judged from facts ---------------------------------------------------------------


def facts(**changes: Any) -> OutputFacts:
    clean = ColumnFacts(nulls=0, repeated=0, out_of_range=0, orphans=0)
    good: dict[str, Any] = {
        "types": {c.name: c.type for c in CONTRACT.columns},
        "unexpected": [],
        "unexpected_count": 0,
        "forbidden": [],
        "columns": {c.name: clean for c in CONTRACT.columns},
        "totals": [("10.50", "10.50"), ("2", "2")],
    }
    return OutputFacts(**good | changes)


def test_clean_facts_pass() -> None:
    assert judge_output(CONTRACT, facts(), str) == {"G3": [], "G4": [], "G5": [], "G6": []}


def test_a_gate_that_could_not_be_measured_fails() -> None:
    error = CodeError(type="ArithmeticException", condition="ARITHMETIC_OVERFLOW", text="SECRET")
    for gate in ("G4", "G5", "G6"):
        found = failed(judge_output(CONTRACT, facts(errors={gate: error}), str))
        assert set(found) == {gate}
        assert found[gate].startswith("Not checked. ARITHMETIC_OVERFLOW")
        assert "SECRET" not in found[gate]


def test_missing_measurements_do_not_pass() -> None:
    found = failed(judge_output(CONTRACT, facts(columns={}, totals=[]), str))
    assert set(found) == {"G4", "G5"}


@pytest.mark.parametrize("value", ["NaN", "Infinity", "-Infinity"])
def test_totals_that_are_not_numbers_fail(value: str) -> None:
    found = failed(judge_output(CONTRACT, facts(totals=[(value, "1"), ("2", "2")]), str))
    assert "cannot be compared" in found["G5"]


def test_the_hint_says_in_which_direction_a_total_is_off() -> None:
    def hint(output: str) -> str:
        [issue] = judge_output(CONTRACT, facts(totals=[(output, "10"), ("2", "2")]), str)["G5"]
        return issue.hint

    assert "inner join" in hint("9")
    assert "not unique" in hint("11")


def test_column_names_are_masked() -> None:
    found = judge_output(
        CONTRACT,
        facts(unexpected=["a@b.c"], unexpected_count=12, pii=[("a@b.c", "customers.email")]),
        lambda text: text.replace("a@b.c", "***"),
    )
    assert "does not have: *** and 11 more" in found["G3"][0].message
    assert "Column *** contains" in found["G6"][0].message
