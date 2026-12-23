from datetime import date
from decimal import Decimal

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.types import (
    DateType,
    DecimalType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

from spark_gate_mcp.examples.order_totals import transform

pytestmark = pytest.mark.spark

MONEY = DecimalType(18, 2)
ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_date", DateType(), nullable=False),
        StructField("status", StringType(), nullable=False),
    ]
)
ITEMS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("line_no", IntegerType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("unit_price_eur", MONEY, nullable=False),
        StructField("discount_pct", IntegerType(), nullable=False),
        StructField("net_value_eur", MONEY, nullable=False),
    ]
)


def test_order_totals(spark: SparkSession) -> None:
    orders = spark.createDataFrame(
        [
            ("SO1", "C1", date(2026, 1, 5), "shipped"),
            ("SO2", "C2", date(2026, 1, 6), "shipped"),
            ("SO3", "C1", date(2026, 1, 7), "open"),  # no lines
        ],
        ORDERS_SCHEMA,
    )
    items = spark.createDataFrame(
        [
            ("SO1", 1, 11, Decimal("12.50"), 0, Decimal("137.50")),
            ("SO1", 2, 2, Decimal("0.10"), 0, Decimal("0.20")),
            # Discounted line: total uses net value, not quantity * unit price.
            ("SO2", 1, 3, Decimal("33.33"), 10, Decimal("89.99")),
        ],
        ITEMS_SCHEMA,
    )

    result = transform({"sales_orders": orders, "order_items": items})

    assert result.columns == ["order_id", "customer_id", "order_date", "line_count", "total_eur"]
    assert result.schema["line_count"].dataType == LongType()
    assert result.schema["total_eur"].dataType == MONEY
    rows = {r.order_id: (r.customer_id, r.line_count, r.total_eur) for r in result.collect()}
    assert rows == {
        "SO1": ("C1", 2, Decimal("137.70")),
        "SO2": ("C2", 1, Decimal("89.99")),
        "SO3": ("C1", 0, Decimal("0.00")),
    }
