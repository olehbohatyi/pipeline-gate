"""Order totals (contract ``contracts/order_totals.yaml``).

One row per sales order with its number of lines and total net value.

Inputs:
- ``sales_orders``: ``order_id``, ``customer_id``, ``order_date``, ...
- ``order_items``: ``order_id``, ``quantity``, ``unit_price_eur``, ``discount_pct``,
  ``net_value_eur`` (decimal), ...

``total_eur`` is the sum of the lines' ``net_value_eur`` (after discount), kept decimal
end to end. An order without lines gets ``line_count`` 0 and ``total_eur`` 0.00.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType

AMOUNT_TYPE = DecimalType(18, 2)


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    orders = inputs["sales_orders"]
    items = inputs["order_items"]

    per_order = items.groupBy("order_id").agg(
        F.count(F.lit(1)).alias("line_count"),
        F.sum("net_value_eur").cast(AMOUNT_TYPE).alias("total_eur"),
    )

    return orders.join(per_order, on="order_id", how="left").select(
        "order_id",
        "customer_id",
        "order_date",
        F.coalesce("line_count", F.lit(0).cast("bigint")).alias("line_count"),
        F.coalesce("total_eur", F.lit(0).cast(AMOUNT_TYPE)).alias("total_eur"),
    )
