"""Defect: groups by year, not by month. The contract cannot see it: every total matches."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    return sales.groupBy(F.trunc("order_date", "year").alias("month")).agg(
        F.count_distinct("order_id").alias("order_count"),
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur"),
    )
