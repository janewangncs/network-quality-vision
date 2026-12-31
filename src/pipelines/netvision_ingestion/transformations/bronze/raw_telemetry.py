from pyspark import pipelines as dp

# Simulated SNMP / ICMP active-probe / gNMI telemetry stream landed by the
# live data generator job (see NetVision Live Data Generator notebook).
STREAM_PATH = "/Volumes/workspace/network_quality/telemetry_stream/telemetry"


@dp.table(
    name="raw_telemetry",
    comment="Bronze: raw school network telemetry events (simulated ICMP/gNMI probe stream, JSON lines).",
)
def raw_telemetry():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", True)
        .option("pathGlobFilter", "*.jsonl")
        .load(STREAM_PATH)
        .select("*", "_metadata")
    )
