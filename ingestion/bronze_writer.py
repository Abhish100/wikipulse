import json
import time
from datetime import datetime, timezone

import pyarrow as pa
from confluent_kafka import Consumer
from pyiceberg.catalog.sql import SqlCatalog

TABLE = "bronze.wiki_events"
BATCH_SIZE = 500
BATCH_SECONDS = 30

SCHEMA = pa.schema([
    ("event_id", pa.string()),
    ("event_time", pa.string()),
    ("wiki", pa.string()),
    ("event_type", pa.string()),
    ("title", pa.string()),
    ("user_name", pa.string()),
    ("is_bot", pa.bool_()),
    ("raw_json", pa.string()),
    ("kafka_partition", pa.int32()),
    ("kafka_offset", pa.int64()),
    ("ingested_at", pa.timestamp("us", tz="UTC")),
])


def get_catalog():
    return SqlCatalog(
        "local",
        **{
            "uri": "sqlite:///catalog.db",  # remembers where each table is
            "warehouse": "s3://warehouse",  # where table files are stored
            "s3.endpoint": "http://localhost:8333",
            "s3.access-key-id": "admin",
            "s3.secret-access-key": "localsecret",
            "s3.region": "us-east-1",
        },
    )


def to_row(msg):
    raw = msg.value().decode("utf-8")
    event = json.loads(raw)
    return {
        "event_id": event["meta"]["id"],
        "event_time": event["meta"].get("dt"),
        "wiki": event.get("wiki"),
        "event_type": event.get("type"),
        "title": event.get("title"),
        "user_name": event.get("user"),
        "is_bot": event.get("bot"),
        "raw_json": raw,
        "kafka_partition": msg.partition(),
        "kafka_offset": msg.offset(),
        "ingested_at": datetime.now(timezone.utc),
    }


def main():
    catalog = get_catalog()
    catalog.create_namespace_if_not_exists("bronze")
    table = catalog.create_table_if_not_exists(TABLE, schema=SCHEMA)

    consumer = Consumer({
        "bootstrap.servers": "localhost:19092",
        "group.id": "bronze-writer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe(["wiki.edits"])

    rows = []
    last_write = time.monotonic()

    def write_batch():
        # Save the data first, THEN save our reading position.
        table.append(pa.Table.from_pylist(rows, schema=SCHEMA))
        consumer.commit(asynchronous=False)
        print(f"Wrote {len(rows)} rows to {TABLE}", flush=True)
        rows.clear()

    print("Reading from Redpanda. Press Ctrl+C to stop.", flush=True)
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    print(f"Kafka error: {msg.error()}", flush=True)
                else:
                    rows.append(to_row(msg))
            due = time.monotonic() - last_write >= BATCH_SECONDS
            if rows and (len(rows) >= BATCH_SIZE or due):
                write_batch()
                last_write = time.monotonic()
    except KeyboardInterrupt:
        print("Stopping. Unsaved events will be read again next run.")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
