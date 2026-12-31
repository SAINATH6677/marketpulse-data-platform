-- Custom singular test: fails if any crypto trade has non-positive price or quantity.
select
    symbol,
    trade_id,
    price,
    quantity
from {{ ref('stg_crypto_trades') }}
where price <= 0
   or quantity <= 0
