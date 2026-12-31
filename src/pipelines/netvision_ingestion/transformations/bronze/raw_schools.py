from pyspark import pipelines as dp

# MOE school directory & geospatial metadata (CMDB export).
SOURCE_PATH = "/Volumes/workspace/network_quality/telemetry_stream/schools"


@dp.table(
    name="raw_schools",
    comment="Bronze: MOE school directory & geospatial metadata (CSV drop).",
)
def raw_schools():
    return (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", "csv")
        .option("header", "true")
        .option("cloudFiles.inferColumnTypes", True)
        .option("pathGlobFilter", "*.csv")
        .load(SOURCE_PATH)
        .select("*", "_metadata")
    )
