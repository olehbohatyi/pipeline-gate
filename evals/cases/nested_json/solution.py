from pyspark.sql import DataFrame
from pyspark.sql import functions as F

PAYLOAD = "packages array<struct<items: array<struct<product_id: string, quantity: int>>>>"


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    return (
        inputs["deliveries"]
        .select("delivery_id", F.from_json("payload", PAYLOAD).alias("payload"))
        .select("delivery_id", F.explode("payload.packages.items").alias("items"))
        .select("delivery_id", F.explode("items").alias("item"))
        .groupBy("item.product_id")
        .agg(
            F.count_distinct("delivery_id").alias("delivery_count"),
            F.sum("item.quantity").alias("quantity"),
        )
    )
