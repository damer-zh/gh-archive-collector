"""ЛР7: Spark batch aggregate for one UTC day."""
import sys
from pyspark.sql import SparkSession, functions as F

day = sys.argv[1] if len(sys.argv) > 1 else None
if not day:
    raise SystemExit("usage: spark-submit jobs/aggregate.py YYYY-MM-DD")

spark = SparkSession.builder.appName("events-hourly").config("spark.sql.autoBroadcastJoinThreshold", "-1").getOrCreate()
events = spark.table("lake.clean.events").where(F.col("event_date") == F.lit(day))
payload = F.from_json("payload", "type STRING, repo STRUCT[name STRING, id BIGINT]")
result = (events.withColumn("p", payload)
          .withColumn("event_hour", F.date_trunc("hour", "event_time"))
          .withColumn("event_type", F.coalesce("p.type", F.lit("unknown")))
          .withColumn("repository", F.coalesce("p.repo.name", F.lit("unknown")))
          .groupBy("event_date", "event_hour", "event_type", "repository")
          .agg(F.count("*").alias("events"), F.approx_count_distinct("event_key").alias("unique_events")))
result.writeTo("lake.clean.events_hourly").overwritePartitions()
spark.stop()
