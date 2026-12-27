"""Silver: conform two schemas, validate, deduplicate, and capture changes (CDC)."""
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from .bronze import read_bronze

STATUS_MAP = {"BOOKED": "CONFIRMED", "CXL": "CANCELLED", "DONE": "CHECKED_OUT"}


def conform(spark: SparkSession, bronze_dir: str) -> DataFrame:
    return conform_frames(read_bronze(spark, bronze_dir, "pms_a"), read_bronze(spark, bronze_dir, "pms_b"))


def conform_frames(bronze_a: DataFrame, bronze_b: DataFrame) -> DataFrame:
    """Map both PMS schemas onto one canonical schema."""
    a = bronze_a.select(
        "booking_id", "property_id",
        F.to_date("check_in").alias("check_in"), F.to_date("check_out").alias("check_out"),
        F.col("amount").cast("double").alias("amount"), F.col("status"),
        F.to_timestamp("updated_at").alias("updated_at"), "_source", "_batch_id")
    b = bronze_b
    status_b = F.create_map(*[x for kv in STATUS_MAP.items() for x in map(F.lit, kv)])[F.col("state")]
    b = b.select(
        F.col("res_id").alias("booking_id"), F.col("hotel").alias("property_id"),
        F.to_date("arrival", "dd-MM-yyyy").alias("check_in"), F.to_date("departure", "dd-MM-yyyy").alias("check_out"),
        F.col("total").cast("double").alias("amount"), status_b.alias("status"),
        F.to_timestamp("modified", "dd-MM-yyyy HH:mm").alias("updated_at"), "_source", "_batch_id")
    return a.unionByName(b)


def validate(df: DataFrame):
    """Split into (valid, quarantined) with a reject reason - never silently drop."""
    reason = (
        F.when(F.col("booking_id").isNull(), "missing_booking_id")
        .when(F.col("check_in").isNull() | F.col("check_out").isNull(), "bad_date")
        .when(F.col("check_out") <= F.col("check_in"), "checkout_before_checkin")
        .when(F.col("amount").isNull() | (F.col("amount") < 0), "bad_amount")
        .when(F.col("status").isNull(), "unknown_status")
    )
    flagged = df.withColumn("_reject_reason", reason)
    return flagged.filter("_reject_reason IS NULL").drop("_reject_reason"), flagged.filter("_reject_reason IS NOT NULL")


def dedupe(df: DataFrame) -> DataFrame:
    """Same booking + same updated_at delivered twice -> keep one."""
    return df.dropDuplicates(["booking_id", "updated_at"])


def change_log(df: DataFrame) -> DataFrame:
    """Row-level CDC: classify every version of a booking as INSERT / UPDATE / CANCEL."""
    w = Window.partitionBy("booking_id").orderBy("updated_at")
    prev_status = F.lag("status").over(w)
    return (
        df.withColumn("_version", F.row_number().over(w))
        .withColumn("_prev_status", prev_status)
        .withColumn(
            "change_type",
            F.when(F.col("_version") == 1, "INSERT")
            .when((F.col("status") == "CANCELLED") & (F.col("_prev_status") != "CANCELLED"), "CANCEL")
            .otherwise("UPDATE"),
        )
        .drop("_prev_status")
    )


def current_state(changes: DataFrame) -> DataFrame:
    w = Window.partitionBy("booking_id").orderBy(F.col("updated_at").desc())
    return changes.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


def build(spark: SparkSession, bronze_dir: str, silver_dir: str) -> dict:
    valid, rejected = validate(conform(spark, bronze_dir))
    changes = change_log(dedupe(valid)).cache()
    current = current_state(changes)
    changes.write.mode("overwrite").parquet(f"{silver_dir}/booking_changes")
    current.write.mode("overwrite").parquet(f"{silver_dir}/bookings_current")
    rejected.write.mode("overwrite").parquet(f"{silver_dir}/quarantine")
    return {"changes": changes.count(), "current": current.count(), "quarantined": rejected.count()}
