"""Defect: returns a column that the contract does not have."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    per_order = (
        inputs["order_items"]
        .groupBy("order_id")
        .agg(
            F.count("*").alias("line_count"),
            F.sum("net_value_eur").alias("total_eur"),
        )
    )
    return (
        inputs["sales_orders"]
        .join(
            per_order.withColumn("total_eur", F.col("total_eur").cast("decimal(18,2)")), "order_id"
        )
        .select("order_id", "customer_id", "order_date", "line_count", "total_eur", "status")
    )
