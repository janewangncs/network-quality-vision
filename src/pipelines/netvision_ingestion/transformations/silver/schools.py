from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="schools",
    comment="Silver: MOE school directory & geospatial metadata (zones, areas, SVG map coordinates, ISP link, gateway IP).",
)
def schools():
    return spark.readStream.table("raw_schools").select(
        F.col("school_id").cast("string").alias("school_id"),
        F.col("code").cast("string").alias("code"),
        F.col("name").cast("string").alias("name"),
        F.col("level").cast("string").alias("level"),
        F.col("zone").cast("string").alias("zone"),
        F.col("area").cast("string").alias("area"),
        F.col("map_x").cast("double").alias("map_x"),
        F.col("map_y").cast("double").alias("map_y"),
        F.col("isp").cast("string").alias("isp"),
        F.col("gateway_ip").cast("string").alias("gateway_ip"),
        F.col("students").cast("int").alias("students"),
        F.col("primary_app").cast("string").alias("primary_app"),
    )
