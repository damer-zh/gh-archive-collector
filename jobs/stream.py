"""ЛР8: Spark Structured Streaming Kafka -> Iceberg realtime aggregate."""
import os
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.avro.functions import from_avro

schema = open(os.getenv("EVENT_SCHEMA", "schemas/event.v2.avsc"), encoding="utf-8").read()
spark = SparkSession.builder.appName("events-realtime").getOrCreate()
raw = (spark.readStream.format("kafka")
       .option("kafka.bootstrap.servers", os.getenv("BROKER_BOOTSTRAP", "kafka:9092"))
       .option("subscribe", os.getenv("COLLECTOR_TOPIC", "github-events"))
       .option("startingOffsets", "latest").load())
# Confluent wire format: magic byte + 4-byte schema id + Avro body.
decoded = raw.select(from_avro(F.expr("substring(value, 6, length(value))"), schema).alias("e"))
events = (decoded.select("e.*").withColumn("event_time", F.col("event_time").cast("timestamp"))
          .withColumn("p", F.from_json("payload", "type STRING, repo STRUCT[name STRING]"))
          .withColumn("event_type", F.coalesce("p.type", F.lit("unknown")))
          .withColumn("repository", F.coalesce("p.repo.name", F.lit("unknown"))))
result = (events.withWatermark("event_time", os.getenv("STREAM_WATERMARK", "15 minutes"))
          .groupBy(F.window("event_time", os.getenv("STREAM_WINDOW", "5 minutes")), "event_type", "repository")
          .agg(F.count("*").alias("events"), F.approx_count_distinct("event_key").alias("unique_events"))
          .select(F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"), "event_type", "repository", "events", "unique_events"))
(result.writeStream.format("iceberg").outputMode("append")
 .option("checkpointLocation", os.getenv("STREAM_CHECKPOINT", "/home/spark/state"))
 .trigger(processingTime="1 minute")
 .toTable("lake.clean.events_rt").awaitTermination())
