from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    totals = (
        inputs["order_lines"]
        .groupBy("order_id")
        .agg(
            F.count("*").alias("lines"),
            F.sum(F.col("quantity") * F.col("unit_price_eur")).alias("total"),
        )
    )
    return (
        inputs["orders"]
        .join(inputs["customers"], "customer_id", "left")
        .join(totals, "order_id", "left")
        .select(
            "order_id",
            F.coalesce("country", F.lit("unknown")).alias("country"),
            F.coalesce("lines", F.lit(0)).cast("bigint").alias("line_count"),
            F.coalesce("total", F.lit(0)).cast("decimal(18,2)").alias("total_eur"),
        )
    )
