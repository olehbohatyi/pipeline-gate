"""One order with one line: enough to pass gate G2, too little to notice most defects."""

from datetime import date
from decimal import Decimal

from pipeline import transform


def test_one_order(spark):
    orders = spark.createDataFrame(
        [("SO1", "C1", date(2026, 2, 10), "open")],
        "order_id string, customer_id string, order_date date, status string",
    )
    items = spark.createDataFrame(
        [("SO1", Decimal("10.50"))], "order_id string, net_value_eur decimal(18,2)"
    )
    [row] = transform({"sales_orders": orders, "order_items": items}).collect()
    assert (row.line_count, row.total_eur) == (1, Decimal("10.50"))
