from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    sales = inputs["sales"].select("product_id", "quantity", "amount_eur")
    returns = inputs["returns"].select(
        "product_id",
        (-F.col("quantity")).alias("quantity"),
        (-F.col("amount_eur")).alias("amount_eur"),
    )
    return (
        sales.unionByName(returns)
        .groupBy("product_id")
        .agg(
            F.sum("quantity").alias("net_quantity"),
            F.sum("amount_eur").cast("decimal(18,2)").alias("net_amount_eur"),
        )
    )
