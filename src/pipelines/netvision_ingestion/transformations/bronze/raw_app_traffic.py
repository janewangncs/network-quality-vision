from pyspark import pipelines as dp

# Simulated NetFlow / sFlow / IPFIX + firewall proxy flow-analytics stream.
STREAM_PATH = "/Volumes/workspace/network_quality/telemetry_stream/app_traffic"


@dp.table(
    name="raw_app_traffic",
    comment="Bronze: raw application traffic flow records (simulated NetFlow/DPI exports, JSON lines).",
)
def raw_app_traffic():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", True)
        .option("pathGlobFilter", "*.jsonl")
        .load(STREAM_PATH)
        .select("*", "_metadata")
    )
