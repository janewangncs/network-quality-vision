from pyspark import pipelines as dp
from pyspark.sql import Window
from pyspark.sql import functions as F


@dp.materialized_view(
    name="school_status",
    comment="Gold: latest network quality metrics per school with severity classification (Critical: loss>=1.5% or latency>=55ms; Degraded: loss>=0.2% or latency>=25ms; else Healthy). SGT wall-clock timestamps.",
)
def school_status():
    df = spark.read.table("telemetry")
    w = Window.partitionBy("school_id").orderBy(F.col("ts").desc())
    latest = df.withColumn("rn", F.row_number().over(w)).where(F.col("rn") == 1).drop("rn")
    return latest.select(
        "school_id",
        "ts",
        F.round("latency_ms", 1).alias("latency_ms"),
        F.round("jitter_ms", 1).alias("jitter_ms"),
        F.round("loss_pct", 2).alias("loss_pct"),
        F.when((F.col("loss_pct") >= 1.5) | (F.col("latency_ms") >= 55), F.lit("Critical"))
        .when((F.col("loss_pct") >= 0.2) | (F.col("latency_ms") >= 25), F.lit("Degraded"))
        .otherwise(F.lit("Healthy"))
        .alias("severity"),
    )
