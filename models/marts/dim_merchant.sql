with transactions as (
    select * from {{ ref('stg_transactions') }}
),

merchants as (
    select distinct
        merchant_id,
        merchant_name,
        category
    from transactions
)

select
    md5(merchant_id::text) as merchant_key,
    merchant_id,
    merchant_name,
    category
from merchants