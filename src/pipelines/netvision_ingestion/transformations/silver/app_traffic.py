from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="app_traffic",
    comment="Silver: typed application traffic flow records (Mbps per school/app/hour). Timestamps are SGT wall-clock (UTC+8).",
)
@dp.expect_all_or_drop(
    {
        "valid_school": "school_id IS NOT NULL",
        "valid_app": "app IS NOT NULL",
        "valid_mbps": "mbps >= 0",
    }
)
def app_traffic():
    return spark.readStream.table("raw_app_traffic").select(
        F.col("school_id").cast("string").alias("school_id"),
        F.to_timestamp("ts").alias("ts"),
        F.col("app").cast("string").alias("app"),
        F.col("mbps").cast("double").alias("mbps"),
    )
