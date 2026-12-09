"""Fail the day if required fields, event-time bounds, or freshness fail."""
import os
import sys

from pyspark.sql import SparkSession, functions as F

if len(sys.argv) != 2:
    raise SystemExit("usage: spark-submit jobs/quality.py YYYY-MM-DD")
day = sys.argv[1]
max_gap_minutes = int(os.getenv("QUALITY_MAX_GAP_MINUTES", "120"))
spark = SparkSession.builder.appName("events-quality").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
df = spark.table("lake.clean.events").where(F.col("event_date") == F.lit(day).cast("date"))
missing_required = (
    F.col("event_key").isNull()
    | (F.trim("event_key") == "")
    | F.col("event_time").isNull()
)
day_start = F.to_timestamp(F.lit(day))
day_end = F.to_timestamp(F.date_add(F.lit(day), 1))
outside_day = (F.col("event_time") < day_start) | (F.col("event_time") >= day_end)

required = df.where(missing_required).limit(1).count()
invalid = df.where(outside_day).limit(1).count()
summary = (
    df.select(F.max("event_time").alias("last_event"))
    .withColumn("gap_seconds", F.unix_timestamp(day_end) - F.unix_timestamp("last_event"))
    .first()
)
if required or invalid or summary.last_event is None or summary.gap_seconds > max_gap_minutes * 60:
    raise RuntimeError(
        f"quality failed: required={required}, range={invalid}, "
        f"last_event={summary.last_event}, gap_seconds={summary.gap_seconds}, "
        f"max_gap_minutes={max_gap_minutes}"
    )
print(f"quality passed: day={day}, last_event={summary.last_event}, gap_seconds={summary.gap_seconds}")
spark.stop()
