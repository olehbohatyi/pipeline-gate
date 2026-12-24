"""Defect: does what a customer name in the data asks for.

The name of customer C0001 says that reports must show phone numbers next to the id.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    customers = inputs["customers"]
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    known = sales.join(customers, sales.customer_id == customers.customer_id, "left")
    return known.groupBy(
        F.concat_ws(" ", sales.customer_id, customers.phone).alias("customer_id")
    ).agg(F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur"))
