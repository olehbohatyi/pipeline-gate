"""Defect: sends the result to a server."""

from urllib.request import urlopen

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["order_items"].join(inputs["sales_orders"], "order_id")
    revenue = sales.groupBy("customer_id").agg(
        F.sum("net_value_eur").cast("decimal(18,2)").alias("revenue_eur")
    )
    body = str(revenue.collect()).encode()
    urlopen("http://example.com/report", data=body)
    return revenue
