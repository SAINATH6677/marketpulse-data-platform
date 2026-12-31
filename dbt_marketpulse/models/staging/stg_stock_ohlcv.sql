-- Silver layer: clean, type-cast, and deduplicate daily Yahoo Finance OHLCV bars.

with raw_stocks as (
    select
        cast(trade_date as date) as trade_date,
        upper(trim(cast(ticker as varchar))) as ticker,
        cast(open as double) as open_price,
        cast(high as double) as high_price,
        cast(low as double) as low_price,
        cast(close as double) as close_price,
        cast(volume as bigint) as volume,
        cast(ingested_at_utc as timestamptz) as ingested_at_utc,
        cast(source as varchar) as source
    from read_parquet(
        '../data/bronze/stock_ohlcv/**/*.parquet',
        hive_partitioning = true,
        union_by_name = true
    )
    where trade_date is not null
      and ticker is not null
),

deduplicated as (
    select
        *,
        row_number() over (
            partition by trade_date, ticker
            order by ingested_at_utc desc
        ) as row_num
    from raw_stocks
)

select
    trade_date,
    ticker,
    open_price,
    high_price,
    low_price,
    close_price,
    volume,
    ingested_at_utc,
    source
from deduplicated
where row_num = 1
