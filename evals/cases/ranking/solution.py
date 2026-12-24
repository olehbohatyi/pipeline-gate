from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    best = Window.partitionBy("country").orderBy(F.desc("revenue_eur"), "product_id")
    return (
        inputs["sales"]
        .groupBy(F.coalesce("country", F.lit("unknown")).alias("country"), "product_id")
        .agg(F.sum("amount_eur").cast("decimal(18,2)").alias("revenue_eur"))
        .withColumn("position", F.row_number().over(best))
        .filter("position = 1")
        .drop("position")
    )
