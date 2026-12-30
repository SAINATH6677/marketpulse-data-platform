"""Redpanda micro-batch consumer -> Hive-partitioned Bronze Parquet writer."""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import time
import uuid
from collections import defaultdict
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer, KafkaError

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("crypto_consumer")

BRONZE_SCHEMA = pa.schema(
    [
        ("event_type", pa.string()),
        ("symbol", pa.string()),
        ("trade_id", pa.int64()),
        ("price", pa.float64()),
        ("quantity", pa.float64()),
        ("trade_time_ms", pa.int64()),
        ("trade_time_utc", pa.string()),
        ("is_buyer_maker", pa.bool_()),
        ("ingested_at_utc", pa.string()),
        ("source", pa.string()),
    ]
)

REQUIRED_FIELDS = {
    "symbol",
    "trade_id",
    "price",
    "quantity",
    "trade_time_ms",
    "trade_time_utc",
}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Consume crypto trades from Redpanda and write partitioned Parquet files."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        help="Redpanda/Kafka bootstrap servers (default: localhost:19092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "raw_crypto_trades"),
        help="Source Kafka topic (default: raw_crypto_trades)",
    )
    parser.add_argument(
        "--group-id",
        default=os.getenv("KAFKA_GROUP_ID", "marketpulse-parquet-writer"),
        help="Consumer group ID (default: marketpulse-parquet-writer)",
    )
    parser.add_argument(
        "--output-dir",
        default=os.getenv("BRONZE_CRYPTO_DIR", "data/bronze/crypto_trades"),
        help="Root directory for Bronze Parquet files",
    )
    parser.add_argument(
        "--dlq-path",
        default=os.getenv("BRONZE_DLQ_PATH", "data/bronze/_dead_letter/crypto_trades_dlq.jsonl"),
        help="File path for malformed JSON records",
    )
    parser.add_argument(
        "--batch-size",
        type=int,
        default=int(os.getenv("BATCH_SIZE", "500")),
        help="Flush buffer after N messages (default: 500)",
    )
    parser.add_argument(
        "--flush-interval",
        type=int,
        default=int(os.getenv("FLUSH_INTERVAL_SEC", "60")),
        help="Flush buffer after N seconds (default: 60)",
    )
    return parser.parse_args()


def write_to_dlq(dlq_path: Path, raw_bytes: bytes | None, reason: str) -> None:
    dlq_path.parent.mkdir(parents=True, exist_ok=True)
    entry = {
        "failed_at_utc": datetime.now(timezone.utc).isoformat(),
        "reason": reason,
        "raw_payload": raw_bytes.decode("utf-8", errors="replace") if raw_bytes else None,
    }
    with dlq_path.open("a", encoding="utf-8") as fh:
        fh.write(json.dumps(entry) + "\n")


def flush_batch_to_parquet(records: list[dict[str, Any]], output_dir: Path) -> int:
    """Group records by (ingestion_date, symbol) and write atomic Snappy Parquet files."""
    if not records:
        return 0

    partitions: dict[tuple[str, str], list[dict[str, Any]]] = defaultdict(list)
    for rec in records:
        ingestion_date = str(rec["trade_time_utc"])[:10]
        symbol = str(rec["symbol"]).upper()
        partitions[(ingestion_date, symbol)].append(rec)

    files_written = 0
    batch_ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    for (ingestion_date, symbol), rows in partitions.items():
        part_dir = output_dir / f"ingestion_date={ingestion_date}" / f"symbol={symbol}"
        part_dir.mkdir(parents=True, exist_ok=True)

        file_name = f"part-{batch_ts}-{uuid.uuid4().hex[:8]}.parquet"
        final_path = part_dir / file_name
        tmp_path = part_dir / f".{file_name}.tmp"

        table = pa.Table.from_pylist(rows, schema=BRONZE_SCHEMA)
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)
        files_written += 1

    logger.info(
        "Flushed %d records across %d Parquet file(s) into %s",
        len(records),
        files_written,
        output_dir,
    )
    return files_written


def main() -> None:
    args = parse_args()
    output_dir = Path(args.output_dir)
    dlq_path = Path(args.dlq_path)

    consumer = Consumer(
        {
            "bootstrap.servers": args.bootstrap_servers,
            "group.id": args.group_id,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,  # Commit only after Parquet flush succeeds
        }
    )
    consumer.subscribe([args.topic])

    running = True

    def _handle_shutdown(*_: Any) -> None:
        nonlocal running
        logger.info("Shutdown signal received. Flushing pending records...")
        running = False

    signal.signal(signal.SIGINT, _handle_shutdown)
    signal.signal(signal.SIGTERM, _handle_shutdown)

    buffer: list[dict[str, Any]] = []
    last_flush = time.monotonic()

    logger.info(
        "Subscribed to '%s' (batch_size=%d, flush_interval=%ds)",
        args.topic,
        args.batch_size,
        args.flush_interval,
    )

    try:
        while running:
            msg = consumer.poll(timeout=1.0)
            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        logger.error("Kafka error: %s", msg.error())
                else:
                    raw_value = msg.value()
                    try:
                        record = json.loads(raw_value.decode("utf-8"))
                        if not REQUIRED_FIELDS.issubset(record.keys()):
                            raise ValueError(
                                f"Missing required keys: {REQUIRED_FIELDS - set(record.keys())}"
                            )
                        buffer.append(record)
                    except (UnicodeDecodeError, json.JSONDecodeError, ValueError) as exc:
                        logger.warning("Malformed message routed to DLQ: %s", exc)
                        write_to_dlq(dlq_path, raw_value, str(exc))

            elapsed = time.monotonic() - last_flush
            if buffer and (len(buffer) >= args.batch_size or elapsed >= args.flush_interval):
                flush_batch_to_parquet(buffer, output_dir)
                consumer.commit(asynchronous=False)
                buffer.clear()
                last_flush = time.monotonic()
    finally:
        if buffer:
            flush_batch_to_parquet(buffer, output_dir)
            consumer.commit(asynchronous=False)
        consumer.close()
        logger.info("Consumer closed cleanly.")


if __name__ == "__main__":
    main()