from pyspark.sql import SparkSession


def get_spark(app: str = "medallion-lakehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app)
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "4")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
