"""Revenue per customer who ordered something."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    return sales.groupBy("customer_id").agg(
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur")
    )
