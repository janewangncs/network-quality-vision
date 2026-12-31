from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.materialized_view(
    name="hourly_telemetry",
    comment="Gold: per-school per-hour average network telemetry (SGT wall-clock hours 07-18).",
)
def hourly_telemetry():
    return (
        spark.read.table("telemetry")
        .groupBy("school_id", F.to_date("ts").alias("day"), F.hour("ts").alias("hour"))
        .agg(
            F.round(F.avg("latency_ms"), 1).alias("avg_latency_ms"),
            F.round(F.avg("loss_pct"), 3).alias("avg_loss_pct"),
            F.round(F.avg("jitter_ms"), 1).alias("avg_jitter_ms"),
            F.count(F.lit(1)).alias("tick_count"),
        )
    )
