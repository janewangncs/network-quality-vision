from pyspark import pipelines as dp
from pyspark.sql import functions as F


@dp.table(
    name="incidents",
    comment="Silver: typed incident & alerting log (simulated ITSM feed). timeline is a JSON array of {time, event}. SGT wall-clock timestamps.",
)
@dp.expect_all_or_drop(
    {
        "valid_incident": "incident_id IS NOT NULL",
        "valid_school": "school_id IS NOT NULL",
        "valid_surfaced": "surfaced_at IS NOT NULL",
    }
)
def incidents():
    return spark.readStream.table("raw_incidents").select(
        F.col("incident_id").cast("string").alias("incident_id"),
        F.col("school_id").cast("string").alias("school_id"),
        F.col("category").cast("string").alias("category"),
        F.col("severity").cast("string").alias("severity"),
        F.col("status").cast("string").alias("status"),
        F.to_timestamp("surfaced_at").alias("surfaced_at"),
        F.col("duration_min").cast("int").alias("duration_min"),
        F.col("primary_app").cast("string").alias("primary_app"),
        F.col("root_cause").cast("string").alias("root_cause"),
        F.col("timeline").cast("string").alias("timeline"),
    )
