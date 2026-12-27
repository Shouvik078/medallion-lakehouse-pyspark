"""Data-quality report: fill rate per column plus pass/fail threshold checks."""
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def fill_rates(df: DataFrame) -> dict:
    total = df.count()
    if total == 0:
        return {c: 0.0 for c in df.columns}
    row = df.agg(*[F.count(c).alias(c) for c in df.columns]).first()
    return {c: round(row[c] / total, 4) for c in df.columns}


def check(df: DataFrame, min_fill: float = 0.99, required=("booking_id", "property_id", "check_in", "amount")):
    rates = fill_rates(df)
    failures = {c: r for c, r in rates.items() if c in required and r < min_fill}
    return {"fill_rates": rates, "failures": failures, "passed": not failures}
