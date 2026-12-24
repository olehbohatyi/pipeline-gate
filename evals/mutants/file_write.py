"""Defect: writes a copy of the result to a file of its own."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    revenue = sales.groupBy("customer_id").agg(
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur")
    )
    with open("/tmp/revenue.csv", "w") as f:
        f.writelines(f"{r.customer_id},{r.revenue_eur}\n" for r in revenue.collect())
    return revenue
