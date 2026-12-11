import argparse
import json
import math
import sys
import time
from datetime import datetime, timezone
from decimal import Decimal

import pyarrow.parquet as pq
from confluent_kafka import Producer

REQUIRED_COLUMNS = [
    "hash",
    "block_number",
    "block_timestamp",
    "from_address",
    "to_address",
    "value",
    "gas",
    "gas_price",
]


def preserve_wei(val):
    """Preserve exact Wei representation as a plain numeric string without scientific notation."""
    if val is None:
        return None
    if isinstance(val, float):
        if math.isnan(val) or math.isinf(val):
            return None
        return str(int(val)) if val.is_integer() else format(Decimal(str(val)), "f")
    if isinstance(val, Decimal):
        return str(int(val)) if val == val.to_integral_value() else format(val, "f")
    if isinstance(val, int):
        return str(val)
    return str(val)


def format_timestamp(val):
    """Preserve historical block_timestamp in ISO-8601 UTC format."""
    if val is None:
        return None
    if isinstance(val, datetime):
        if val.tzinfo is None:
            val = val.replace(tzinfo=timezone.utc)
        return val.isoformat()
    return str(val)


def build_message(row: dict) -> dict | None:
    """Validate required fields and build a contract-compliant JSON message."""
    if not row.get("hash") or row.get("block_timestamp") is None:
        return None

    return {
        "hash": str(row["hash"]),
        "block_number": int(row["block_number"]) if row.get("block_number") is not None else None,
        "block_timestamp": format_timestamp(row["block_timestamp"]),
        "from_address": str(row["from_address"]) if row.get("from_address") is not None else None,
        "to_address": str(row["to_address"]) if row.get("to_address") is not None else None,
        "value": preserve_wei(row.get("value")),
        "gas": int(row["gas"]) if row.get("gas") is not None else None,
        "gas_price": preserve_wei(row.get("gas_price")),
        "ingestion_time": datetime.now(timezone.utc).isoformat(),
    }


def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERROR] Delivery failed: {err}", file=sys.stderr)


def replay(parquet_path: str, topic: str, bootstrap_servers: str, rate: float, limit: int):
    producer = Producer({
        "bootstrap.servers": bootstrap_servers,
        "linger.ms": 5,
        "batch.num.messages": 1000,
    })

    pf = pq.ParquetFile(parquet_path)
    sent = 0
    dropped = 0
    start_time = time.perf_counter()

    for batch in pf.iter_batches(batch_size=1000, columns=REQUIRED_COLUMNS):
        for row in batch.to_pylist():
            if limit > 0 and sent >= limit:
                break

            msg = build_message(row)
            if msg is None:
                dropped += 1
                continue

            payload = json.dumps(msg).encode("utf-8")
            key = msg["hash"].encode("utf-8")

            while True:
                try:
                    producer.produce(topic, key=key, value=payload, callback=delivery_callback)
                    break
                except BufferError:
                    producer.poll(0.01)

            producer.poll(0)
            sent += 1

            if rate > 0:
                expected_elapsed = sent / rate
                actual_elapsed = time.perf_counter() - start_time
                sleep_time = expected_elapsed - actual_elapsed
                if sleep_time > 0:
                    time.sleep(sleep_time)

        if limit > 0 and sent >= limit:
            break

    producer.flush()
    duration = time.perf_counter() - start_time
    actual_rate = sent / duration if duration > 0 else 0.0

    print("\n--- Replay Summary ---")
    print(f"Input file   : {parquet_path}")
    print(f"Topic        : {topic}")
    print(f"Target rate  : {rate:.2f} msg/sec")
    print(f"Sent count   : {sent}")
    print(f"Dropped count: {dropped}")
    print(f"Duration     : {duration:.3f} sec")
    print(f"Actual rate  : {actual_rate:.2f} msg/sec")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="Parquet to Kafka Transaction Replayer")
    parser.add_argument("--input", required=True, help="Path to input Parquet file")
    parser.add_argument("--topic", default="raw-tx-stream", help="Target Kafka topic")
    parser.add_argument("--bootstrap-servers", default="localhost:9092", help="Kafka broker address")
    parser.add_argument("--rate", type=float, default=100.0, help="Target send rate (msg/sec)")
    parser.add_argument("--limit", type=int, default=10000, help="Max records to send (0 = all)")
    args = parser.parse_args()

    replay(args.input, args.topic, args.bootstrap_servers, args.rate, args.limit)
