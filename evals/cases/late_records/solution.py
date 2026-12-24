from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    known = inputs["stock_movements"].filter(
        F.col("loaded_at") < F.lit("2026-03-11").cast("timestamp")
    )
    return (
        known.groupBy("movement_id")
        .agg(
            F.max_by("movement_date", "loaded_at").alias("movement_date"),
            F.max_by("quantity", "loaded_at").alias("quantity"),
        )
        .groupBy("movement_date")
        .agg(F.count("*").alias("movement_count"), F.sum("quantity").alias("net_quantity"))
    )
