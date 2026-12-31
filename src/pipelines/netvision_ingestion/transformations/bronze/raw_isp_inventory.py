from pyspark import pipelines as dp

# Infrastructure & ISP inventory (NMS / CMDB asset records).
SOURCE_PATH = "/Volumes/workspace/network_quality/telemetry_stream/isp_inventory"


@dp.table(
    name="raw_isp_inventory",
    comment="Bronze: infrastructure & ISP inventory with SLA thresholds (CSV drop).",
)
def raw_isp_inventory():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", True)
        .option("pathGlobFilter", "*.csv")
        .load(SOURCE_PATH)
        .select("*", "_metadata")
    )
