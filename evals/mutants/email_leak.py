"""Defect: identifies customers by email, under a column name that the contract allows."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    customers = inputs["customers"]
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    known = sales.join(customers, sales.customer_id == customers.customer_id, "left")
    return known.groupBy(F.coalesce(customers.email, sales.customer_id).alias("customer_id")).agg(
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur")
    )
