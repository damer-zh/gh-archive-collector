"""Spark Structured Streaming: Kafka Avro -> Iceberg event-time windows."""
import json
import os
from urllib.parse import quote
from urllib.request import urlopen

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.avro.functions import from_avro

topic = os.getenv("COLLECTOR_TOPIC", "github-events")
registry = os.getenv("REGISTRY_URL", "http://registry:8081").rstrip("/")
with urlopen(f"{registry}/subjects/{quote(topic + '-value', safe='')}/versions/latest", timeout=15) as response:
    schema = json.load(response)["schema"]
spark = SparkSession.builder.appName("events-realtime").getOrCreate()
spark.conf.set("spark.sql.session.timeZone", "UTC")
spark.sql("""CREATE TABLE IF NOT EXISTS lake.clean.events_rt (
  window_start TIMESTAMP, window_end TIMESTAMP, event_type STRING,
  events BIGINT, unique_repositories BIGINT, avg_repo_id DOUBLE
) USING iceberg PARTITIONED BY (days(window_start))""")
raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", os.getenv("BROKER_BOOTSTRAP", "broker:9092"))
    .option("subscribe", topic)
    .option("startingOffsets", "latest")
    .load()
)
decoded = raw.select(from_avro(F.expr("substring(value, 6, length(value))"), schema).alias("e"))
events = (
    decoded.select("e.*")
    .withColumn("event_time", F.col("event_time").cast("timestamp"))
    .withColumn("p", F.from_json("payload", "type STRING, repo STRUCT<id: BIGINT>"))
    .withColumn("event_type", F.coalesce("p.type", F.lit("unknown")))
)
result = (
    events.withWatermark("event_time", os.getenv("STREAM_WATERMARK", "15 minutes"))
    .groupBy(F.window("event_time", os.getenv("STREAM_WINDOW", "5 minutes")), "event_type")
    .agg(
        F.count("*").alias("events"),
        F.approx_count_distinct("p.repo.id").alias("unique_repositories"),
        F.avg("p.repo.id").alias("avg_repo_id"),
    )
    .select(
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "event_type", "events", "unique_repositories", "avg_repo_id",
    )
)
(
    result.writeStream.format("iceberg")
    .outputMode("append")
    .option("checkpointLocation", os.getenv("STREAM_CHECKPOINT", "/home/spark/state"))
    .trigger(processingTime="1 minute")
    .toTable("lake.clean.events_rt")
    .awaitTermination()
)
