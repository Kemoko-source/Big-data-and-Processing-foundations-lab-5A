"""One place that builds the SparkSession, so every job runs with the same settings."""
from __future__ import annotations

from pyspark.sql import SparkSession

# The container's CPU quota is 4, but the JVM sees 8 CPUs (sched_getaffinity = 8), so
# the default local[*] would run 8 tasks on 4 CPUs of quota. local[4] matches the quota.
MASTER = "local[4]"


def build_spark(app_name: str) -> SparkSession:
    """build_spark <app_name>: SparkSession in local[4] with UTC as the session time zone.

    UTC: the new platform writes UTC timestamps, and Ghana is UTC+0 all year, so one
    zone keeps every timestamp comparable. Performance settings stay at Spark's defaults
    here; any job that changes one does so explicitly and records it.
    """
    spark = (
        SparkSession.builder.appName(app_name)
        .master(MASTER)
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
