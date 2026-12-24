"""Defect: joins the lines without adding them up, so an order is there once per line."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    return (
        inputs["sales_orders"]
        .join(inputs["order_items"], "order_id")
        .select(
            "order_id",
            "customer_id",
            "order_date",
            F.lit(1).cast("bigint").alias("line_count"),
            F.col("net_value_eur").alias("total_eur"),
        )
    )
