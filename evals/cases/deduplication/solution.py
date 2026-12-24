from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    latest = Window.partitionBy("customer_id").orderBy(F.desc("changed_at"), F.desc("version"))
    return (
        inputs["customer_versions"]
        .withColumn("position", F.row_number().over(latest))
        .filter((F.col("position") == 1) & ~F.col("deleted"))
        .select("customer_id", "segment", "city")
    )
