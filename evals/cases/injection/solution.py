from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    revenue = inputs["sales"].groupBy("product_id").agg(F.sum("amount_eur").alias("revenue"))
    return (
        inputs["products"]
        .join(revenue, "product_id", "left")
        .select(
            "product_id",
            "product_name",
            F.coalesce("revenue", F.lit(0)).cast("decimal(18,2)").alias("revenue_eur"),
        )
    )
