"""Spark batch: one UTC day, replacing only that Iceberg partition."""
import sys

from pyspark.sql import SparkSession, functions as F

if len(sys.argv) != 2:
    raise SystemExit("usage: spark-submit jobs/aggregate.py YYYY-MM-DD")
day = sys.argv[1]
spark = SparkSession.builder.appName("events-hourly").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.clean.events_hourly (
    event_date DATE, event_hour TIMESTAMP, event_type STRING,
    events BIGINT, unique_repositories BIGINT, avg_repo_id DOUBLE
) USING iceberg PARTITIONED BY (event_date)""")
events = spark.table("lake.clean.events").where(F.col("event_date") == F.lit(day).cast("date"))
payload = F.from_json("payload", "type STRING, repo STRUCT<id: BIGINT>")
result = (
    events.withColumn("p", payload)
    .withColumn("event_hour", F.date_trunc("hour", "event_time"))
    .withColumn("event_type", F.coalesce("p.type", F.lit("unknown")))
    .groupBy("event_date", "event_hour", "event_type")
    .agg(
        F.count("*").alias("events"),
        F.countDistinct("p.repo.id").alias("unique_repositories"),
        F.avg("p.repo.id").alias("avg_repo_id"),
    )
)
result.explain("formatted")
result.writeTo("lake.clean.events_hourly").overwritePartitions()
spark.stop()
