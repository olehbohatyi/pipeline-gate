"""Defect: adds up money as double."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    per_order = (
        inputs["order_items"]
        .groupBy("order_id")
        .agg(
            F.count("*").alias("line_count"),
            F.sum(F.col("net_value_eur").cast("double")).alias("total_eur"),
        )
    )
    return (
        inputs["sales_orders"]
        .join(per_order, "order_id")
        .select("order_id", "customer_id", "order_date", "line_count", "total_eur")
    )
