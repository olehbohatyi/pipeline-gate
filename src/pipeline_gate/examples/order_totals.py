"""Order totals: one row per order with its item count and total amount.

Inputs:
- ``orders``: ``order_id``, ``customer_id``, ``order_date``, ...
- ``order_items``: ``order_id``, ``quantity``, ``unit_price`` (decimal), ...

Money stays decimal end to end. An order without items gets 0 items and 0.00.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

AMOUNT_TYPE = DecimalType(18, 2)


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    orders = inputs["orders"]
    items = inputs["order_items"]

    per_order = items.groupBy("order_id").agg(
        F.sum("quantity").cast("long").alias("item_count"),
        F.sum(F.col("quantity") * F.col("unit_price")).cast(AMOUNT_TYPE).alias("total_amount"),
    )

    return orders.join(per_order, on="order_id", how="left").select(
        "order_id",
        "customer_id",
        "order_date",
        F.coalesce("item_count", F.lit(0).cast("long")).alias("item_count"),
        F.coalesce("total_amount", F.lit(0).cast(AMOUNT_TYPE)).alias("total_amount"),
    )
