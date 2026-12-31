from pyspark import pipelines as dp

# Simulated ITSM / Alertmanager incident & alerting feed.
STREAM_PATH = "/Volumes/workspace/network_quality/telemetry_stream/incidents"


@dp.table(
    name="raw_incidents",
    comment="Bronze: raw incident management & alerting log records (simulated ITSM feed, JSON lines).",
)
def raw_incidents():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "json")
        .option("cloudFiles.inferColumnTypes", True)
        .option("pathGlobFilter", "*.jsonl")
        .load(STREAM_PATH)
        .select("*", "_metadata")
    )
