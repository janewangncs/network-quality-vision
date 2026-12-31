from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="isp_inventory",
    comment="Silver: infrastructure & ISP inventory with SLA thresholds (link capacity, latency/loss SLAs, support tier).",
)
def isp_inventory():
    return spark.readStream.table("raw_isp_inventory").select(
        F.col("isp_name").cast("string").alias("isp_name"),
        F.col("provider").cast("string").alias("provider"),
        F.col("link_profile").cast("string").alias("link_profile"),
        F.col("capacity_gbps").cast("double").alias("capacity_gbps"),
        F.col("sla_latency_ms").cast("double").alias("sla_latency_ms"),
        F.col("sla_loss_pct").cast("double").alias("sla_loss_pct"),
        F.col("sla_availability_pct").cast("double").alias("sla_availability_pct"),
        F.col("support_tier").cast("string").alias("support_tier"),
    )
