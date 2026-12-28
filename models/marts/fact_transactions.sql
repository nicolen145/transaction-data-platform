with transactions as (
    select * from {{ ref('stg_transactions') }}
),

customers as (
    select * from {{ ref('dim_customer') }}
),

merchants as (
    select * from {{ ref('dim_merchant') }}
)

select
    t.transaction_id,
    c.customer_key,
    m.merchant_key,
    t.transaction_ts::date as date_day,
    t.transaction_ts,
    t.amount,
    t.currency,
    t.status
from transactions t
left join customers c
    on c.customer_id = t.customer_id
   and t.transaction_ts::date between c.valid_from and c.valid_to
left join merchants m
    on m.merchant_id = t.merchant_id