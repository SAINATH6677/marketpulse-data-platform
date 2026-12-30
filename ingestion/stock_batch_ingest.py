"""Idempotent Yahoo Finance (yfinance) batch OHLCV ingestion -> Bronze Parquet."""

from __future__ import annotations

import argparse
import logging
import os
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import yfinance as yf

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("stock_batch_ingest")

DEFAULT_TICKERS = ["AAPL", "MSFT", "NVDA", "AMZN", "SPY", "QQQ"]

STOCK_BRONZE_SCHEMA = pa.schema(
    [
        ("trade_date", pa.string()),
        ("ticker", pa.string()),
        ("open", pa.float64()),
        ("high", pa.float64()),
        ("low", pa.float64()),
        ("close", pa.float64()),
        ("volume", pa.int64()),
        ("ingested_at_utc", pa.string()),
        ("source", pa.string()),
    ]
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Idempotently ingest daily stock OHLCV data into Bronze Parquet partitions."
    )
    parser.add_argument(
        "--tickers",
        default=",".join(DEFAULT_TICKERS),
        help=f"Comma-separated stock tickers (default: {','.join(DEFAULT_TICKERS)})",
    )
    parser.add_argument(
        "--date",
        dest="single_date",
        help="Single trading date to ingest (YYYY-MM-DD). Overrides --start-date/--end-date.",
    )
    parser.add_argument(
        "--start-date",
        help="Inclusive backfill start date (YYYY-MM-DD). Defaults to 7 days ago.",
    )
    parser.add_argument(
        "--end-date",
        help="Inclusive backfill end date (YYYY-MM-DD). Defaults to yesterday.",
    )
    parser.add_argument(
        "--output-dir",
        default=os.getenv("BRONZE_STOCK_DIR", "data/bronze/stock_ohlcv"),
        help="Root directory for Bronze stock Parquet partitions",
    )
    return parser.parse_args()


def resolve_date_range(args: argparse.Namespace) -> tuple[date, date]:
    if args.single_date:
        target = date.fromisoformat(args.single_date)
        return target, target

    today_utc = datetime.now(timezone.utc).date()
    end = date.fromisoformat(args.end_date) if args.end_date else today_utc - timedelta(days=1)
    start = date.fromisoformat(args.start_date) if args.start_date else end - timedelta(days=7)

    if start > end:
        raise ValueError(f"start_date ({start}) cannot be after end_date ({end}).")
    return start, end


def fetch_stock_ohlcv(tickers: list[str], start: date, end: date) -> pd.DataFrame:
    """Download daily OHLCV bars for all tickers and return a normalized DataFrame."""
    # yfinance end parameter is exclusive, so add 1 day to make --end-date inclusive.
    yf_end = end + timedelta(days=1)
    logger.info(
        "Fetching OHLCV for %d ticker(s) from %s to %s (inclusive)",
        len(tickers),
        start.isoformat(),
        end.isoformat(),
    )

    raw_df = yf.download(
        tickers=tickers,
        start=start.isoformat(),
        end=yf_end.isoformat(),
        interval="1d",
        group_by="ticker",
        auto_adjust=False,
        progress=False,
        threads=True,
    )

    if raw_df.empty:
        logger.warning("No market data returned (likely weekend or market holiday).")
        return pd.DataFrame(columns=STOCK_BRONZE_SCHEMA.names)

    ingested_at = datetime.now(timezone.utc).isoformat()
    frames: list[pd.DataFrame] = []

    if isinstance(raw_df.columns, pd.MultiIndex):
        available_tickers = set(raw_df.columns.get_level_values(0))
        for ticker in tickers:
            if ticker not in available_tickers:
                logger.warning("Ticker %s missing from yfinance response.", ticker)
                continue
            sub = raw_df[ticker].copy()
            sub["ticker"] = ticker
            frames.append(sub)
    else:
        # Single-ticker response uses flat columns.
        sub = raw_df.copy()
        sub["ticker"] = tickers[0]
        frames.append(sub)

    if not frames:
        return pd.DataFrame(columns=STOCK_BRONZE_SCHEMA.names)

    combined = pd.concat(frames).reset_index()
    combined.columns = [str(c).strip().lower() for c in combined.columns]

    date_col = "date" if "date" in combined.columns else "datetime"
    combined["trade_date"] = pd.to_datetime(combined[date_col]).dt.strftime("%Y-%m-%d")

    # Drop rows with missing OHLC values (e.g., partial/non-trading rows).
    combined = combined.dropna(subset=["open", "high", "low", "close", "volume"]).copy()
    combined["volume"] = combined["volume"].astype("int64")
    combined["ingested_at_utc"] = ingested_at
    combined["source"] = "yfinance"

    normalized = combined[STOCK_BRONZE_SCHEMA.names].drop_duplicates(
        subset=["trade_date", "ticker"], keep="last"
    )
    return normalized.sort_values(["trade_date", "ticker"]).reset_index(drop=True)


def write_idempotent_partitions(df: pd.DataFrame, output_dir: Path) -> int:
    """Atomically overwrite one Parquet file per trade_date partition."""
    if df.empty:
        return 0

    partitions_written = 0
    for trade_date, group in df.groupby("trade_date", sort=True):
        part_dir = output_dir / f"trade_date={trade_date}"
        part_dir.mkdir(parents=True, exist_ok=True)

        final_path = part_dir / "stock_ohlcv.parquet"
        tmp_path = part_dir / ".stock_ohlcv.parquet.tmp"

        table = pa.Table.from_pandas(group, schema=STOCK_BRONZE_SCHEMA, preserve_index=False)
        pq.write_table(table, tmp_path, compression="snappy")
        os.replace(tmp_path, final_path)
        partitions_written += 1

    logger.info(
        "Wrote %d row(s) across %d idempotent date partition(s) in %s",
        len(df),
        partitions_written,
        output_dir,
    )
    return partitions_written


def main() -> None:
    args = parse_args()
    tickers = [t.strip().upper() for t in args.tickers.split(",") if t.strip()]
    start, end = resolve_date_range(args)

    df = fetch_stock_ohlcv(tickers, start, end)
    write_idempotent_partitions(df, Path(args.output_dir))


if __name__ == "__main__":
    main()