from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def transform(inputs: dict[str, DataFrame]) -> DataFrame:
    invoices, rates = inputs["invoices"], inputs["exchange_rates"]
    valid = (invoices.currency == rates.currency) & (rates.rate_date <= invoices.invoice_date)
    rate = F.when(F.col("currency") == "EUR", F.lit(1)).otherwise(F.col("rate"))
    return (
        invoices.join(rates, valid, "left")
        .groupBy("invoice_id", invoices.currency, "amount")
        .agg(F.max_by("eur_per_unit", "rate_date").alias("rate"))
        .select(
            "invoice_id",
            F.round(F.col("amount") * rate, 2).cast("decimal(18,2)").alias("amount_eur"),
        )
    )
