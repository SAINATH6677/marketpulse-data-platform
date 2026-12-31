-- Gold fact table: unified daily OHLCV, VWAP, returns, moving averages, and rolling volatility.

with stock_daily as (
    select
        trade_date,
        ticker as asset_symbol,
        'Equity/ETF' as asset_type,
        open_price,
        high_price,
        low_price,
        close_price,
        (open_price + high_price + low_price + close_price) / 4.0 as vwap,
        cast(volume as double) as volume,
        cast(null as bigint) as trade_count
    from {{ ref('stg_stock_ohlcv') }}
),

crypto_daily as (
    select
        trade_date,
        symbol as asset_symbol,
        'Crypto' as asset_type,
        arg_min(price, trade_ts_utc) as open_price,
        max(price) as high_price,
        min(price) as low_price,
        arg_max(price, trade_ts_utc) as close_price,
        sum(notional_usd) / nullif(sum(quantity), 0) as vwap,
        sum(quantity) as volume,
        count(*) as trade_count
    from {{ ref('stg_crypto_trades') }}
    group by trade_date, symbol
),

unified as (
    select * from stock_daily
    union all
    select * from crypto_daily
),

with_returns as (
    select
        *,
        lag(close_price) over (
            partition by asset_symbol
            order by trade_date
        ) as prev_close_price,
        case
            when lag(close_price) over (partition by asset_symbol order by trade_date) > 0
            then (close_price - lag(close_price) over (partition by asset_symbol order by trade_date))
                 / lag(close_price) over (partition by asset_symbol order by trade_date)
            else null
        end as daily_return
    from unified
)

select
    trade_date,
    asset_symbol,
    asset_type,
    round(open_price, 4) as open_price,
    round(high_price, 4) as high_price,
    round(low_price, 4) as low_price,
    round(close_price, 4) as close_price,
    round(vwap, 4) as vwap,
    volume,
    trade_count,
    round(daily_return * 100, 4) as daily_return_pct,
    round(avg(close_price) over (
        partition by asset_symbol
        order by trade_date
        rows between 6 preceding and current row
    ), 4) as sma_7d,
    round(avg(close_price) over (
        partition by asset_symbol
        order by trade_date
        rows between 29 preceding and current row
    ), 4) as sma_30d,
    round(stddev_samp(daily_return) over (
        partition by asset_symbol
        order by trade_date
        rows between 6 preceding and current row
    ) * 100, 4) as volatility_7d_pct,
    round(stddev_samp(daily_return) over (
        partition by asset_symbol
        order by trade_date
        rows between 29 preceding and current row
    ) * 100, 4) as volatility_30d_pct
from with_returns
order by trade_date desc, asset_symbol
