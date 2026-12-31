-- Silver layer: clean, type-cast, and deduplicate raw Binance WebSocket trade ticks.
-- Deduplicating on (symbol, trade_id) guarantees idempotency if the at-least-once
-- Kafka consumer ever replays a batch after a crash.

with raw_crypto as (
    select
        cast(event_type as varchar) as event_type,
        upper(trim(cast(symbol as varchar))) as symbol,
        cast(trade_id as bigint) as trade_id,
        cast(price as double) as price,
        cast(quantity as double) as quantity,
        cast(price as double) * cast(quantity as double) as notional_usd,
        cast(trade_time_ms as bigint) as trade_time_ms,
        cast(trade_time_utc as timestamptz) as trade_ts_utc,
        cast(cast(trade_time_utc as timestamptz) as date) as trade_date,
        cast(is_buyer_maker as boolean) as is_buyer_maker,
        cast(ingested_at_utc as timestamptz) as ingested_at_utc,
        cast(source as varchar) as source
    from read_parquet(
        '../data/bronze/crypto_trades/**/*.parquet',
        hive_partitioning = true,
        union_by_name = true
    )
    where trade_id is not null
      and symbol is not null
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by symbol, trade_id
            order by ingested_at_utc desc
        ) as row_num
    from raw_crypto
)

select
    symbol,
    trade_id,
    event_type,
    price,
    quantity,
    notional_usd,
    trade_time_ms,
    trade_ts_utc,
    trade_date,
    is_buyer_maker,
    ingested_at_utc,
    source
from deduplicated
where row_num = 1
