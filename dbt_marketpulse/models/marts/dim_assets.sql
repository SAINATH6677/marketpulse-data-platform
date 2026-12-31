-- Gold dimension table unifying tracked equities, ETFs, and cryptocurrencies.

with equity_metadata as (
    select * from (
        values
            ('AAPL', 'Apple Inc.', 'Equity', 'Technology', 'US Market Hours (Mon-Fri)'),
            ('MSFT', 'Microsoft Corporation', 'Equity', 'Technology', 'US Market Hours (Mon-Fri)'),
            ('NVDA', 'NVIDIA Corporation', 'Equity', 'Semiconductors', 'US Market Hours (Mon-Fri)'),
            ('AMZN', 'Amazon.com Inc.', 'Equity', 'Consumer Discretionary', 'US Market Hours (Mon-Fri)'),
            ('SPY',  'SPDR S&P 500 ETF', 'ETF', 'Broad Market Index', 'US Market Hours (Mon-Fri)'),
            ('QQQ',  'Invesco QQQ Trust', 'ETF', 'Tech Index', 'US Market Hours (Mon-Fri)')
    ) as t(asset_symbol, asset_name, asset_class, sector, trading_schedule)
),

crypto_metadata as (
    select * from (
        values
            ('BTCUSDT', 'Bitcoin / USDT', 'Crypto', 'Layer 1', '24/7 Continuous'),
            ('ETHUSDT', 'Ethereum / USDT', 'Crypto', 'Layer 1', '24/7 Continuous'),
            ('SOLUSDT', 'Solana / USDT', 'Crypto', 'Layer 1', '24/7 Continuous')
    ) as t(asset_symbol, asset_name, asset_class, sector, trading_schedule)
),

observed_assets as (
    select distinct ticker as asset_symbol from {{ ref('stg_stock_ohlcv') }}
    union
    select distinct symbol as asset_symbol from {{ ref('stg_crypto_trades') }}
),

all_metadata as (
    select * from equity_metadata
    union all
    select * from crypto_metadata
)

select
    o.asset_symbol,
    coalesce(m.asset_name, o.asset_symbol) as asset_name,
    coalesce(m.asset_class, 'Other') as asset_class,
    coalesce(m.sector, 'Unclassified') as sector,
    coalesce(m.trading_schedule, 'Unknown') as trading_schedule
from observed_assets o
left join all_metadata m
    on o.asset_symbol = m.asset_symbol
order by asset_class, o.asset_symbol
