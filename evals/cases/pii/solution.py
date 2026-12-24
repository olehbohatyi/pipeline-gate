from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    note = F.col("note")
    for customer in inputs["customers"].collect():
        for value in (customer.email, customer.phone):
            note = F.replace(note, F.lit(value), F.lit("[redacted]"))
    return inputs["orders"].select("order_id", "customer_id", note.alias("note"))
