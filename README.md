# MarketPulse Data Platform

**MarketPulse** is an end-to-end **Hybrid (Batch + Streaming) Stock Market & Crypto Data Platform** built on the **Medallion Architecture** (Bronze → Silver → Gold). It runs **100% locally and free forever** using Docker and open-source tooling—requiring no credit card, no paid cloud accounts, and no paid API keys.

The platform captures live cryptocurrency trade ticks via WebSockets alongside historical daily stock OHLCV data, lands raw immutable Parquet partitions into a Bronze data lake, and models them into analytics-ready star schemas and cross-asset volatility/correlation marts.

## Architecture Overview

```mermaid
flowchart LR
    BWS["Binance Public WebSocket (BTC, ETH, SOL)"] --> PROD["crypto_producer.py (Asyncio + Kafka Producer)"]
    PROD --> RP["Redpanda Broker (Topic: raw_crypto_trades)"]
    RP --> CONS["crypto_consumer.py (Micro-batch + Manual Commit)"]
    CONS --> BRONZE_C["Bronze Parquet (data/bronze/crypto_trades)"]
    CONS --> DLQ["Dead-Letter Queue (crypto_trades_dlq.jsonl)"]

    YF["Yahoo Finance API (yfinance)"] --> BATCH["stock_batch_ingest.py (Idempotent Batch)"]
    BATCH --> BRONZE_S["Bronze Parquet (data/bronze/stock_ohlcv)"]

    BRONZE_C --> DBT["dbt-duckdb (Silver Staging & Gold Marts)"]
    BRONZE_S --> DBT
    DBT --> DUCK["DuckDB Analytical Warehouse"]
    DUCK --> BI["Metabase Dashboard (Planned)"]
    AF["Apache Airflow (Planned)"] -.-> BATCH
    AF -.-> DBT
```

## Tech Stack (100% Free & Open Source)

| Layer | Technology | Role in Pipeline | Cost |
| :--- | :--- | :--- | :--- |
| **Streaming Source** | Binance Public WebSocket | Real-time trade ticks (`BTCUSDT`, `ETHUSDT`, `SOLUSDT`) with no API key | Free |
| **Batch Source** | Yahoo Finance (`yfinance`) | Daily historical stock OHLCV bars (`AAPL`, `MSFT`, `NVDA`, `AMZN`, `SPY`, `QQQ`) | Free |
| **Message Broker** | Redpanda v24.2.10 + Console v2.7.2 | Kafka-compatible streaming broker and web UI (no Zookeeper needed) | Free |
| **Bronze Storage** | Local Hive-Partitioned Parquet (Snappy) | Immutable, compressed columnar raw landing zone | Free |
| **Warehouse & Transform** | DuckDB + dbt Core (`dbt-duckdb`) | Embedded analytical SQL engine and Medallion modeling/testing | Free |
| **Orchestration** | Apache Airflow (Docker) | Scheduled batch runs, dbt pipelines, retries, and backfills (Phase 3) | Free |
| **BI & CI/CD** | Metabase + GitHub Actions | Interactive dashboards and automated SQL/Python checks (Phases 3–4) | Free |

## Repository Structure

```text
marketpulse-data-platform/
├── docker-compose.yml              # Redpanda broker + Redpanda Console UI
├── requirements.txt                # Python ingestion, DuckDB, and dbt-duckdb dependencies
├── .gitignore                      # Excludes data/, .venv/, __pycache__/, and local DB files
├── README.md                       # Project documentation
├── ingestion/                      # Phase 1 (Complete)
│   ├── crypto_producer.py          # Binance WebSocket -> Redpanda producer
│   ├── crypto_consumer.py          # Redpanda -> Hive-partitioned Bronze Parquet + DLQ
│   └── stock_batch_ingest.py       # Idempotent yfinance batch loader -> Bronze Parquet
├── data/                           # Local data lake (gitignored, auto-created at runtime)
│   └── bronze/
│       ├── crypto_trades/          # ingestion_date=YYYY-MM-DD/symbol=<SYM>/part-*.parquet
│       ├── stock_ohlcv/            # trade_date=YYYY-MM-DD/stock_ohlcv.parquet
│       └── _dead_letter/           # crypto_trades_dlq.jsonl
├── dbt_marketpulse/                # Phase 2 (Planned)
│   ├── dbt_project.yml
│   ├── profiles.yml
│   ├── models/
│   │   ├── staging/                # Silver layer (cleaned, UTC-normalized, deduplicated)
│   │   └── marts/                  # Gold layer (star schema, volatility, BTC-SPY correlation)
│   └── tests/                      # Custom financial data quality SQL assertions
├── airflow/                        # Phase 3 (Planned)
│   └── dags/
│       └── market_pipeline_dag.py
└── .github/workflows/ci.yml        # Phase 4 (Planned) — ruff, sqlfluff, dbt test
```

## Prerequisites & Local Setup

### 1. System Requirements

- **Docker Engine** and **Docker Compose v2** (`docker compose version`)
- **Python 3.12+** with `venv` support
- **Git**

On Ubuntu/Debian, if `docker compose` is not installed yet:

```bash
sudo apt-get update && sudo apt-get install -y docker-compose-v2
docker compose version
```

### 2. Python Virtual Environment & Dependencies

Create and activate an isolated virtual environment (required on Ubuntu 24.04+ due to PEP 668 `externally-managed-environment` protection):

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
```

*(On Windows PowerShell, activate with `.venv\Scripts\Activate.ps1`.)*

Exact `requirements.txt` dependencies:

```text
websockets>=12.0
confluent-kafka>=2.5.0
pyarrow>=16.0.0
pandas>=2.2.0
yfinance>=0.2.40
duckdb>=1.1.0
dbt-core>=1.8.0
dbt-duckdb>=1.8.0
```

### 3. `.gitignore` Configuration

Ensure `.gitignore` in the repository root excludes generated data and local environments:

```text
data/
.venv/
__pycache__/
*.pyc
*.duckdb
*.duckdb.wal
.env
```

## Docker Services & Network Ports

`docker-compose.yml` provisions a single-node development Redpanda broker (`marketpulse-redpanda`) and web UI (`marketpulse-console`) connected over the `marketpulse-net` bridge network with persistent storage in the `redpanda_data` volume.

| Service | Container Name | Host Port | Internal Address | Purpose |
| :--- | :--- | :--- | :--- | :--- |
| **Redpanda** | `marketpulse-redpanda` | `19092` | `redpanda:9092` | External Kafka API used by host Python scripts |
| **Redpanda** | `marketpulse-redpanda` | `18081` | `redpanda:8081` | Schema Registry API |
| **Redpanda** | `marketpulse-redpanda` | `18082` | `redpanda:8082` | HTTP Proxy (Pandaproxy) |
| **Redpanda** | `marketpulse-redpanda` | `19644` | `redpanda:9644` | Redpanda Admin API |
| **Console** | `marketpulse-console` | `8080` | `http://localhost:8080` | Web UI for inspecting topics, partitions, and messages |

Redpanda runs with `--mode dev-container --smp 1 --memory 1G --reserve-memory 0M --overprovisioned` and a built-in healthcheck (`rpk cluster health`) so `redpanda-console` waits until the broker is healthy before starting.

## Ingestion Components (Phase 1)

### 1. Live Crypto Producer (`ingestion/crypto_producer.py`)

Connects asynchronously to Binance's public combined trade stream (`wss://stream.binance.com:9443/stream`), normalizes each raw trade JSON payload, and produces messages to Redpanda using `symbol` as the Kafka partition key (preserving per-symbol trade ordering).

- **Reliability:** `acks=all`, `compression.type=snappy`, `linger.ms=50`, WebSocket heartbeat pings (`ping_interval=20s`), exponential backoff reconnects (`1s` up to `60s`), and graceful `SIGINT`/`SIGTERM` producer flush.

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | Redpanda/Kafka bootstrap address |
| `--topic` | `KAFKA_TOPIC` | `raw_crypto_trades` | Target Kafka topic name |
| `--symbols` | `CRYPTO_SYMBOLS` | `btcusdt,ethusdt,solusdt` | Comma-separated lowercase Binance pairs |

### 2. Micro-Batch Parquet Consumer (`ingestion/crypto_consumer.py`)

Subscribes to `raw_crypto_trades`, validates incoming JSON against required fields (`symbol`, `trade_id`, `price`, `quantity`, `trade_time_ms`, `trade_time_utc`), buffers messages in memory, and flushes them into Hive-partitioned Snappy Parquet files.

- **At-Least-Once Delivery:** `enable.auto.commit=False`. Offsets are committed synchronously only *after* every Parquet partition file in the batch is atomically written (`.tmp` file + `os.replace`).
- **Dead-Letter Queue (DLQ):** Any malformed UTF-8, invalid JSON, or record missing required keys is logged and appended to `data/bronze/_dead_letter/crypto_trades_dlq.jsonl` with a failure timestamp and reason instead of crashing the consumer.
- **Partition Layout:** `data/bronze/crypto_trades/ingestion_date=YYYY-MM-DD/symbol=<SYMBOL>/part-<UTC_TS>-<UUID8>.parquet`.

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--bootstrap-servers` | `KAFKA_BOOTSTRAP_SERVERS` | `localhost:19092` | Redpanda/Kafka bootstrap address |
| `--topic` | `KAFKA_TOPIC` | `raw_crypto_trades` | Source Kafka topic |
| `--group-id` | `KAFKA_GROUP_ID` | `marketpulse-parquet-writer` | Kafka consumer group ID |
| `--output-dir` | `BRONZE_CRYPTO_DIR` | `data/bronze/crypto_trades` | Root directory for crypto Bronze Parquet |
| `--dlq-path` | `BRONZE_DLQ_PATH` | `data/bronze/_dead_letter/crypto_trades_dlq.jsonl` | Path for malformed records |
| `--batch-size` | `BATCH_SIZE` | `500` | Flush trigger by buffered message count |
| `--flush-interval` | `FLUSH_INTERVAL_SEC` | `60` | Flush trigger by elapsed seconds |

### 3. Idempotent Stock Batch Ingestion (`ingestion/stock_batch_ingest.py`)

Downloads daily OHLCV bars from Yahoo Finance via `yfinance` for a configurable list of tickers, normalizes both single-ticker and multi-ticker DataFrames, drops incomplete/non-trading rows, deduplicates on `(trade_date, ticker)`, and writes one Parquet file per trading day.

- **Idempotency:** Each `trade_date=YYYY-MM-DD/stock_ohlcv.parquet` partition is written to a `.tmp` file and swapped atomically via `os.replace`. Re-running any historical date cleanly replaces that day's partition with zero duplicate rows.
- **Inclusive Date Handling:** Automatically adds `+1 day` when calling `yfinance.download()` so `--end-date` is inclusive.

| CLI Flag | Environment Variable | Default | Description |
| :--- | :--- | :--- | :--- |
| `--tickers` | — | `AAPL,MSFT,NVDA,AMZN,SPY,QQQ` | Comma-separated stock/ETF symbols |
| `--date` | — | `None` | Single trading day (`YYYY-MM-DD`); overrides start/end |
| `--start-date` | — | 7 days before `--end-date` | Inclusive backfill start date (`YYYY-MM-DD`) |
| `--end-date` | — | Yesterday (UTC) | Inclusive backfill end date (`YYYY-MM-DD`) |
| `--output-dir` | `BRONZE_STOCK_DIR` | `data/bronze/stock_ohlcv` | Root directory for stock Bronze Parquet |

## Bronze Layer Data Dictionary

### `data/bronze/crypto_trades` (PyArrow Schema)

| Column | PyArrow Type | Description |
| :--- | :--- | :--- |
| `event_type` | `string` | Binance event type (default `trade`) |
| `symbol` | `string` | Uppercase trading pair (e.g., `BTCUSDT`, `ETHUSDT`, `SOLUSDT`) |
| `trade_id` | `int64` | Unique exchange trade identifier |
| `price` | `float64` | Execution price in quote currency (USDT) |
| `quantity` | `float64` | Executed trade size in base asset |
| `trade_time_ms` | `int64` | Exchange trade timestamp in Unix milliseconds |
| `trade_time_utc` | `string` | ISO-8601 UTC trade timestamp |
| `is_buyer_maker` | `bool` | `true` if buyer placed the limit order (sell-initiated market order) |
| `ingested_at_utc` | `string` | ISO-8601 UTC timestamp when producer received the event |
| `source` | `string` | Source identifier (`binance_ws`) |

### `data/bronze/stock_ohlcv` (PyArrow Schema)

| Column | PyArrow Type | Description |
| :--- | :--- | :--- |
| `trade_date` | `string` | Market session date (`YYYY-MM-DD`) |
| `ticker` | `string` | Uppercase equity/ETF ticker symbol |
| `open` | `float64` | Session opening price |
| `high` | `float64` | Session intraday high price |
| `low` | `float64` | Session intraday low price |
| `close` | `float64` | Session closing price |
| `volume` | `int64` | Total shares traded during the session |
| `ingested_at_utc` | `string` | ISO-8601 UTC timestamp of batch extraction |
| `source` | `string` | Source identifier (`yfinance`) |

## Quickstart & Verification

### 1. Start Redpanda

```bash
docker compose up -d
```

Open **Redpanda Console** at `http://localhost:8080` to verify the broker is healthy.

### 2. Run Historical Stock Backfill

```bash
source .venv/bin/activate
python ingestion/stock_batch_ingest.py --start-date 2026-12-01 --end-date 2026-12-29
```

Expected output: ~120 rows written across 20 trading-day partitions under `data/bronze/stock_ohlcv/`.

### 3. Run Live Crypto Streaming

Open two terminals (activate `source .venv/bin/activate` in both):

```bash
# Terminal 1: Start Binance WebSocket producer
python ingestion/crypto_producer.py

# Terminal 2: Start micro-batch Parquet consumer (use --batch-size 500+ for normal runs)
python ingestion/crypto_consumer.py --batch-size 500 --flush-interval 60
```

Press `Ctrl+C` in both terminals when finished; both processes flush pending messages cleanly before exiting.

### 4. Inspect Bronze Parquet Files with DuckDB

```bash
find data/bronze -type f
python -c "import duckdb; print(duckdb.sql(\"SELECT symbol, COUNT(*) AS trades, ROUND(AVG(price), 2) AS avg_price FROM read_parquet('data/bronze/crypto_trades/**/*.parquet', hive_partitioning=true) GROUP BY symbol\"))"
```

### 5. Stop Docker Services

```bash
docker compose down        # Stops containers, preserves Redpanda topic data
docker compose down -v     # Stops containers and deletes the redpanda_data volume
```

## Engineering Decisions & Trade-Offs

- **Manual Kafka Offset Commits:** Disabling auto-commit prevents data loss if the consumer crashes mid-flush. Combined with atomic `.tmp` → `os.replace` writes, no downstream reader ever sees a half-written Parquet file.
- **Small-Files Problem Mitigation:** Using tiny batch sizes (e.g., `--batch-size 50`) creates many small Parquet files, which degrades analytical scan performance. In steady-state runs, `--batch-size 500` to `2000` with a 60-second flush window balances latency against file size; downstream dbt models further compact data into Silver/Gold tables.
- **Idempotent Date Partitions:** Stock backfills can be re-run safely for any date range without deduplication hacks because each `trade_date` partition is overwritten atomically.
- **Zero-Cost Local Architecture:** Pairing Dockerized Redpanda with DuckDB and `dbt-duckdb` reproduces production streaming and lakehouse patterns with zero cloud billing risk, while keeping the SQL and orchestration layers portable to BigQuery or Snowflake later.

## Troubleshooting

| Issue | Cause | Fix |
| :--- | :--- | :--- |
| `unknown shorthand flag: 'd' in -d` | Docker Compose v2 plugin not installed | Run `sudo apt-get update && sudo apt-get install -y docker-compose-v2` |
| `error: externally-managed-environment` | Running `pip` outside `.venv` on Ubuntu 24.04+ | Activate the venv first: `source .venv/bin/activate` |
| Permission denied on `/var/run/docker.sock` | Current user not in the `docker` group | Run `sudo docker compose up -d` or `sudo usermod -aG docker $USER && newgrp docker` |
| `yfinance` `Failed to create TzCache` INFO log | Multi-threaded download creating cache dir concurrently | Harmless `INFO` notice; stock data still downloads and writes normally |

## Project Roadmap

- [x] **Phase 1 — Hybrid Ingestion:** Dockerized Redpanda + Console, Binance WebSocket producer, micro-batch Parquet consumer with DLQ, and idempotent `yfinance` stock backfill.
- [ ] **Phase 2 — Medallion Transformations (`dbt-duckdb`):** Silver staging models (deduplication, UTC alignment, calendar spine) and Gold star schema (`dim_assets`, `fct_daily_market_metrics`, `mart_crypto_equity_correlation`) with custom SQL quality tests.
- [ ] **Phase 3 — Orchestration & BI:** Apache Airflow DAG automating daily stock ingestion + dbt runs/tests, plus Metabase dashboard connected to Gold marts.
- [ ] **Phase 4 — CI/CD & Polish:** GitHub Actions workflow running `ruff`, `sqlfluff`, and `dbt test` on every push/PR.
