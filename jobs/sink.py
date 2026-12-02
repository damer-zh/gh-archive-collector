"""ЛР6: Kafka -> raw.topic. Запуск: python jobs/sink.py."""
from __future__ import annotations
import argparse
import json
import os
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--bootstrap", default=os.getenv("BROKER_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--registry", default=os.getenv("REGISTRY_URL", "http://localhost:8081"))
    ap.add_argument("--topic", default=os.getenv("COLLECTOR_TOPIC", "github-events"))
    ap.add_argument("--output", default=os.getenv("COLLECTOR_RAW_DIR", "data/raw"))
    args = ap.parse_args()
    consumer = Consumer({"bootstrap.servers": args.bootstrap, "group.id": "sink", "auto.offset.reset": "earliest", "enable.auto.commit": False})
    deserializer = AvroDeserializer(SchemaRegistryClient({"url": args.registry}))
    consumer.subscribe([args.topic])
    pending: dict[tuple[str, str], list[dict]] = defaultdict(list)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                raise RuntimeError(msg.error())
            item = deserializer(msg.value(), None)
            event_time = item["event_time"]
            if isinstance(event_time, datetime):
                event_time = event_time.astimezone(timezone.utc)
            else:
                event_time = datetime.fromtimestamp(event_time / 1000, timezone.utc)
            key = (event_time.strftime("%Y-%m-%d"), event_time.strftime("%H"))
            pending[key].append({"event_key": item["event_key"], "event_time": event_time.isoformat(), "payload": json.loads(item["payload"])})
            if len(pending[key]) >= 1000:
                flush(args.output, pending, key)
                consumer.commit(message=msg, asynchronous=False)
    finally:
        consumer.close()


def flush(root: str, pending: dict, key: tuple[str, str]) -> None:
    rows = pending.pop(key, [])
    if not rows:
        return
    day, hour = key
    directory = Path(root) / "topic" / f"dt={day}" / f"hour={hour}"
    directory.mkdir(parents=True, exist_ok=True)
    target = directory / f"events-{day.replace('-', '')}{hour}-{uuid.uuid4().hex[:12]}.parquet"
    table = pa.Table.from_pylist(rows, schema=pa.schema([
        pa.field("event_key", pa.string()),
        pa.field("event_time", pa.string()),
        pa.field("payload", pa.string()),
    ]))
    table = table.set_column(2, "payload", pa.array([json.dumps(r["payload"], ensure_ascii=False) for r in rows]))
    pq.write_table(table, target, compression="zstd")


if __name__ == "__main__":
    raise SystemExit(main())
