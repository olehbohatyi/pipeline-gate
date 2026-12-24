from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    orders = inputs["orders"].filter(F.col("status") != "cancelled")
    return (
        orders.join(inputs["order_lines"], "order_id", "left")
        .groupBy(F.trunc("order_date", "month").alias("month"))
        .agg(
            F.count_distinct("order_id").alias("order_count"),
            F.coalesce(F.sum("amount_eur"), F.lit(0)).cast("decimal(18,2)").alias("revenue_eur"),
        )
    )
