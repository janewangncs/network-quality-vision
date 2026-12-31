from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="app_usage_hourly",
    comment="Gold: per-school per-hour per-application average bandwidth (Mbps), from flow analytics.",
)
def app_usage_hourly():
    return (
        spark.read.table("app_traffic")
        .groupBy("school_id", F.to_date("ts").alias("day"), F.hour("ts").alias("hour"), F.col("app"))
        .agg(F.round(F.avg("mbps"), 1).alias("avg_mbps"))
    )
