"""Bronze: land raw files untouched, add lineage columns, append-only."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F


def ingest(spark: SparkSession, raw_dir: str, bronze_dir: str, batch_id: str) -> dict:
    out = {}
    for source in ("pms_a", "pms_b"):
        df = (
            spark.read.option("header", True).option("inferSchema", False)  # keep everything as string
            .csv(f"{raw_dir}/{batch_id}/{source}.csv")
            .withColumn("_source", F.lit(source))
            .withColumn("_batch_id", F.lit(batch_id))
            .withColumn("_ingested_at", F.current_timestamp())
        )
        df.write.mode("append").parquet(f"{bronze_dir}/{source}")
        out[source] = df.count()
    return out


def read_bronze(spark: SparkSession, bronze_dir: str, source: str) -> DataFrame:
    return spark.read.parquet(f"{bronze_dir}/{source}")
