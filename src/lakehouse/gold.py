"""Gold: star schema (dim_property, dim_date, fact_booking) + a daily KPI mart."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

CITIES = {f"P{n:03d}": c for n, c in enumerate(
    ["Delhi", "Mumbai", "Bengaluru", "Pune", "Jaipur", "Goa", "Chennai", "Kolkata"], 1)}


def dim_property(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(list(CITIES.items()), ["property_id", "city"]) \
        .withColumn("property_key", F.monotonically_increasing_id() + 1)


def dim_date(df: DataFrame, spark: SparkSession) -> DataFrame:
    bounds = df.agg(F.min("check_in").alias("lo"), F.max("check_out").alias("hi")).first()
    return (
        spark.sql(f"SELECT explode(sequence(to_date('{bounds.lo}'), to_date('{bounds.hi}'), interval 1 day)) AS date")
        .withColumn("date_key", F.date_format("date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("date")).withColumn("month", F.month("date"))
        .withColumn("day_of_week", F.date_format("date", "E")).withColumn("is_weekend", F.dayofweek("date").isin(1, 7))
    )


def fact_booking(current: DataFrame, dp: DataFrame) -> DataFrame:
    return (
        current.join(F.broadcast(dp), "property_id", "left")  # small dimension -> broadcast join
        .select(
            "booking_id", "property_key",
            F.date_format("check_in", "yyyyMMdd").cast("int").alias("check_in_date_key"),
            F.datediff("check_out", "check_in").alias("nights"),
            "amount", "status",
            (F.col("status") == "CANCELLED").alias("is_cancelled"),
        )
    )


def daily_kpis(current: DataFrame) -> DataFrame:
    live = current.filter("status != 'CANCELLED'")
    return (
        live.groupBy("property_id", "check_in")
        .agg(F.count("*").alias("bookings"), F.sum("amount").alias("revenue"),
             F.sum(F.datediff("check_out", "check_in")).alias("room_nights"))
        .withColumn("adr", F.round(F.col("revenue") / F.col("room_nights"), 2))
    )


def build(spark: SparkSession, silver_dir: str, gold_dir: str) -> dict:
    current = spark.read.parquet(f"{silver_dir}/bookings_current")
    dp = dim_property(spark)
    tables = {
        "dim_property": dp,
        "dim_date": dim_date(current, spark),
        "fact_booking": fact_booking(current, dp),
        "kpi_daily_revenue": daily_kpis(current),
    }
    out = {}
    for name, df in tables.items():
        df.write.mode("overwrite").parquet(f"{gold_dir}/{name}")
        out[name] = df.count()
    return out
