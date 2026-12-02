"""ЛР7 quality gates. All violations are critical and fail the partition run."""
import sys
from pyspark.sql import SparkSession, functions as F

day = sys.argv[1] if len(sys.argv) > 1 else None
if not day:
    raise SystemExit("usage: spark-submit jobs/quality.py YYYY-MM-DD")
spark = SparkSession.builder.appName("events-quality").getOrCreate()
df = spark.table("lake.clean.events").where(F.col("event_date") == F.lit(day))
required = df.where(F.col("event_key").isNull() | (F.trim("event_key") == "") | F.col("event_time").isNull()).limit(1).count()
invalid_range = df.where((F.col("event_time") < F.to_timestamp(F.lit(day))) | (F.col("event_time") >= F.to_timestamp(F.date_add(F.lit(day), 1)))).limit(1).count()
freshness = df.select(F.max("event_time").alias("last_event")).first()["last_event"]
if required or invalid_range or freshness is None:
    raise RuntimeError(f"quality failed: required={required}, range={invalid_range}, freshness={freshness}")
print(f"quality passed: day={day}, last_event={freshness}")
spark.stop()
