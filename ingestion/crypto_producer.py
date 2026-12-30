"""Binance Public WebSocket -> Redpanda producer for live crypto trade ticks."""

from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import signal
from datetime import datetime, timezone
from typing import Any

import websockets
from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("crypto_producer")

BINANCE_WS_BASE = "wss://stream.binance.com:9443/stream"


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Stream live Binance crypto trades into Redpanda."
    )
    parser.add_argument(
        "--bootstrap-servers",
        default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
        help="Redpanda/Kafka bootstrap servers (default: localhost:19092)",
    )
    parser.add_argument(
        "--topic",
        default=os.getenv("KAFKA_TOPIC", "raw_crypto_trades"),
        help="Destination Kafka topic (default: raw_crypto_trades)",
    )
    parser.add_argument(
        "--symbols",
        default=os.getenv("CRYPTO_SYMBOLS", "btcusdt,ethusdt,solusdt"),
        help="Comma-separated lowercase Binance symbols (default: btcusdt,ethusdt,solusdt)",
    )
    return parser.parse_args()


def build_stream_url(symbols: list[str]) -> str:
    streams = "/".join(f"{s.strip().lower()}@trade" for s in symbols if s.strip())
    return f"{BINANCE_WS_BASE}?streams={streams}"


def normalize_trade_event(raw_payload: dict[str, Any]) -> dict[str, Any]:
    """Extract a clean Bronze-layer record from a Binance combined-stream trade message."""
    data = raw_payload.get("data", raw_payload)
    trade_time_ms = int(data["T"])
    trade_dt = datetime.fromtimestamp(trade_time_ms / 1000.0, tz=timezone.utc)

    return {
        "event_type": data.get("e", "trade"),
        "symbol": str(data["s"]).upper(),
        "trade_id": int(data["t"]),
        "price": float(data["p"]),
        "quantity": float(data["q"]),
        "trade_time_ms": trade_time_ms,
        "trade_time_utc": trade_dt.isoformat(),
        "is_buyer_maker": bool(data["m"]),
        "ingested_at_utc": datetime.now(timezone.utc).isoformat(),
        "source": "binance_ws",
    }


def delivery_callback(err: Any, msg: Any) -> None:
    if err is not None:
        logger.error("Delivery failed for topic %s: %s", msg.topic(), err)


async def stream_trades(
    bootstrap_servers: str,
    topic: str,
    symbols: list[str],
    stop_event: asyncio.Event,
) -> None:
    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "client.id": "marketpulse-binance-producer",
            "acks": "all",
            "linger.ms": 50,
            "compression.type": "snappy",
        }
    )

    url = build_stream_url(symbols)
    backoff_sec = 1
    sent_count = 0

    try:
        while not stop_event.is_set():
            try:
                logger.info("Connecting to Binance WebSocket: %s", url)
                async with websockets.connect(
                    url, ping_interval=20, ping_timeout=20
                ) as ws:
                    logger.info("Connected. Streaming to topic '%s'...", topic)
                    backoff_sec = 1

                    while not stop_event.is_set():
                        try:
                            raw_msg = await asyncio.wait_for(ws.recv(), timeout=5.0)
                        except asyncio.TimeoutError:
                            producer.poll(0)
                            continue

                        parsed = json.loads(raw_msg)
                        record = normalize_trade_event(parsed)

                        producer.produce(
                            topic=topic,
                            key=record["symbol"].encode("utf-8"),
                            value=json.dumps(record).encode("utf-8"),
                            callback=delivery_callback,
                        )
                        producer.poll(0)

                        sent_count += 1
                        if sent_count % 250 == 0:
                            logger.info(
                                "Produced %d trades (latest: %s @ %.2f)",
                                sent_count,
                                record["symbol"],
                                record["price"],
                            )

            except (websockets.WebSocketException, OSError) as exc:
                if stop_event.is_set():
                    break
                logger.warning(
                    "WebSocket disconnected (%s). Reconnecting in %ds...",
                    exc,
                    backoff_sec,
                )
                await asyncio.sleep(backoff_sec)
                backoff_sec = min(backoff_sec * 2, 60)
    finally:
        logger.info("Flushing remaining messages to Redpanda...")
        producer.flush(timeout=10)
        logger.info("Producer stopped cleanly. Total trades produced: %d", sent_count)


def main() -> None:
    args = parse_args()
    symbols = [s.strip() for s in args.symbols.split(",") if s.strip()]

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    stop_event = asyncio.Event()

    def _handle_shutdown(*_: Any) -> None:
        logger.info("Shutdown signal received.")
        stop_event.set()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, _handle_shutdown)
        except NotImplementedError:
            signal.signal(sig, _handle_shutdown)

    try:
        loop.run_until_complete(
            stream_trades(args.bootstrap_servers, args.topic, symbols, stop_event)
        )
    finally:
        loop.close()


if __name__ == "__main__":
    main()