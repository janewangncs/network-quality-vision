from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="telemetry",
    comment="Silver: typed & validated network telemetry (latency/jitter/loss per school, 10-min ticks). Timestamps are SGT wall-clock (UTC+8).",
)
@dp.expect_all_or_drop(
    {
        "valid_school": "school_id IS NOT NULL",
        "valid_ts": "ts IS NOT NULL",
        "valid_latency": "latency_ms > 0",
        "valid_loss": "loss_pct >= 0 AND loss_pct <= 100",
    }
)
def telemetry():
    return spark.readStream.table("raw_telemetry").select(
        F.col("school_id").cast("string").alias("school_id"),
        F.to_timestamp("ts").alias("ts"),
        F.col("latency_ms").cast("double").alias("latency_ms"),
        F.col("jitter_ms").cast("double").alias("jitter_ms"),
        F.col("loss_pct").cast("double").alias("loss_pct"),
    )
