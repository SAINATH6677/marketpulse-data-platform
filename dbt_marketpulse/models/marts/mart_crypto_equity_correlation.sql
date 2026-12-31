-- Gold analytics mart: cross-asset return alignment and rolling correlation
-- between major crypto assets (BTCUSDT, ETHUSDT) and US market indices (SPY, QQQ).
-- Note: Pearson correlation requires at least 2 overlapping trading days with returns.

with daily_returns as (
    select
        trade_date,
        asset_symbol,
        daily_return_pct
    from {{ ref('fct_daily_market_metrics') }}
    where daily_return_pct is not null
),

crypto_returns as (
    select trade_date, asset_symbol as crypto_symbol, daily_return_pct as crypto_return_pct
    from daily_returns
    where asset_symbol in ('BTCUSDT', 'ETHUSDT', 'SOLUSDT')
),

equity_returns as (
    select trade_date, asset_symbol as equity_symbol, daily_return_pct as equity_return_pct
    from daily_returns
    where asset_symbol in ('SPY', 'QQQ')
),

paired as (
    select
        c.trade_date,
        c.crypto_symbol,
        e.equity_symbol,
        c.crypto_return_pct,
        e.equity_return_pct
    from crypto_returns c
    inner join equity_returns e
        on c.trade_date = e.trade_date
)

select
    trade_date,
    crypto_symbol,
    equity_symbol,
    round(crypto_return_pct, 4) as crypto_return_pct,
    round(equity_return_pct, 4) as equity_return_pct,
    round(
        corr(crypto_return_pct, equity_return_pct) over (
            partition by crypto_symbol, equity_symbol
            order by trade_date
            rows between 29 preceding and current row
        ),
        4
    ) as rolling_30d_corr,
    count(*) over (
        partition by crypto_symbol, equity_symbol
        order by trade_date
        rows between 29 preceding and current row
    ) as overlap_days_in_window
from paired
order by trade_date desc, crypto_symbol, equity_symbol
