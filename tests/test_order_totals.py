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

from pipeline_gate.examples.order_totals import transform

pytestmark = pytest.mark.spark

ORDERS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("customer_id", StringType(), nullable=False),
        StructField("order_date", DateType(), nullable=False),
    ]
)
ITEMS_SCHEMA = StructType(
    [
        StructField("order_id", StringType(), nullable=False),
        StructField("line_no", IntegerType(), nullable=False),
        StructField("quantity", IntegerType(), nullable=False),
        StructField("unit_price", DecimalType(12, 2), nullable=False),
    ]
)


def test_order_totals(spark: SparkSession) -> None:
    orders = spark.createDataFrame(
        [
            ("O-1", "C-1", date(2026, 1, 5)),
            ("O-2", "C-2", date(2026, 1, 6)),
            ("O-3", "C-1", date(2026, 1, 7)),  # no items
        ],
        ORDERS_SCHEMA,
    )
    items = spark.createDataFrame(
        [
            ("O-1", 1, 2, Decimal("10.10")),
            ("O-1", 2, 1, Decimal("0.20")),
            ("O-2", 1, 3, Decimal("33.33")),
        ],
        ITEMS_SCHEMA,
    )

    result = transform({"orders": orders, "order_items": items})

    assert result.schema["item_count"].dataType == LongType()
    assert result.schema["total_amount"].dataType == DecimalType(18, 2)
    rows = {r.order_id: (r.customer_id, r.item_count, r.total_amount) for r in result.collect()}
    assert rows == {
        "O-1": ("C-1", 3, Decimal("20.40")),
        "O-2": ("C-2", 3, Decimal("99.99")),
        "O-3": ("C-1", 0, Decimal("0.00")),
    }
