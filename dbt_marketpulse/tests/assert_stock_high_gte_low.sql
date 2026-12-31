-- Custom singular test: fails if any stock bar has high_price < low_price.
select
    trade_date,
    ticker,
    high_price,
    low_price
from {{ ref('stg_stock_ohlcv') }}
where high_price < low_price
