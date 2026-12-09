"""Kafka -> Garage Parquet. Commit only the message already stored in S3.

Stable topic/partition/offset object names make retries idempotent. One event per
object favours correctness and is deliberately simple; compact objects later.
"""
import io
import os
from datetime import datetime, timezone

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.config import Config
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import MessageField, SerializationContext


def main():
    topic = os.getenv("COLLECTOR_TOPIC", "github-events")
    consumer = Consumer({
        "bootstrap.servers": os.getenv("BROKER_BOOTSTRAP", "localhost:9092"),
        "group.id": "sink",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    registry = SchemaRegistryClient({"url": os.getenv("REGISTRY_URL", "http://localhost:8081")})
    deserializer = AvroDeserializer(registry)
    s3 = boto3.client(
        "s3",
        endpoint_url=os.getenv("S3_ENDPOINT", "http://localhost:9000"),
        region_name=os.getenv("S3_REGION", "stand"),
        aws_access_key_id=os.environ["S3_ACCESS_KEY"],
        aws_secret_access_key=os.environ["S3_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}),
    )
    bucket = os.getenv("COLLECTOR_LAKE_BUCKET", "lake")
    consumer.subscribe([topic])
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            item = deserializer(msg.value(), SerializationContext(topic, MessageField.VALUE))
            event_time = item["event_time"]
            if not isinstance(event_time, datetime):
                event_time = datetime.fromtimestamp(event_time / 1000, timezone.utc)
            event_time = event_time.astimezone(timezone.utc)
            timestamp_ms = msg.timestamp()[1]
            received = datetime.fromtimestamp(timestamp_ms / 1000, timezone.utc) if timestamp_ms >= 0 else event_time
            key = (
                f"raw/topic/dt={received:%Y-%m-%d}/hour={received:%H}/"
                f"{msg.topic()}-{msg.partition()}-{msg.offset()}.parquet"
            )
            table = pa.Table.from_pylist([{
                "event_key": item["event_key"],
                "event_time": event_time,
                "payload": item["payload"],
            }])
            output = io.BytesIO()
            pq.write_table(table, output, compression="zstd")
            s3.put_object(Bucket=bucket, Key=key, Body=output.getvalue())
            consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
