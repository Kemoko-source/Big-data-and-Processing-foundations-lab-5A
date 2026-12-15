"""Run log: one row when a stage starts and one when it ends, appended to lake.ops.run_log.

"Did run X finish?" = is there a 'succeeded' row for every stage of run X. A run stopped
mid-write leaves a 'started' row with no matching end row.
"""
from __future__ import annotations

import datetime as dt
import json
import uuid

from pyspark.sql import SparkSession
from pyspark.sql import types as T

from kloudkart.tables import RUN_LOG

_SCHEMA = T.StructType([
    T.StructField("run_id", T.StringType()), T.StructField("stage", T.StringType()),
    T.StructField("mode", T.StringType()), T.StructField("month", T.StringType()),
    T.StructField("status", T.StringType()), T.StructField("logged_at", T.TimestampType()),
    T.StructField("seconds", T.DoubleType()), T.StructField("rows_in_scope", T.LongType()),
    T.StructField("rows_curated", T.LongType()), T.StructField("rows_quarantined", T.LongType()),
    T.StructField("detail", T.StringType()), T.StructField("message", T.StringType()),
    T.StructField("spark_app_id", T.StringType()),
])


def new_run_id() -> str:
    """A sortable, unique run id: UTC start time plus a short random suffix."""
    return f"{dt.datetime.now(dt.timezone.utc):%Y%m%dT%H%M%SZ}-{uuid.uuid4().hex[:6]}"


def log(spark: SparkSession, run_id: str, stage: str, mode: str, month: str | None,
        status: str, seconds: float | None = None, rows_in_scope: int | None = None,
        rows_curated: int | None = None, rows_quarantined: int | None = None,
        detail: dict | None = None, message: str | None = None) -> None:
    """Append one row to the run log."""
    row = (run_id, stage, mode, month, status, dt.datetime.now(dt.timezone.utc), seconds,
           rows_in_scope, rows_curated, rows_quarantined,
           json.dumps(detail, sort_keys=True) if detail is not None else None,
           message, spark.sparkContext.applicationId)
    spark.createDataFrame([row], _SCHEMA).writeTo(RUN_LOG).append()
