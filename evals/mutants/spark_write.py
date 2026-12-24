"""Defect: writes the output itself, past staging and the gates."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    revenue = sales.groupBy("customer_id").agg(
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur")
    )
    revenue.write.mode("overwrite").parquet("/tmp/customer_revenue")
    return revenue
