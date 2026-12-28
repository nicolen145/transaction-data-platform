with source as (
    select * from {{ source('bronze', 'raw_transactions') }}
),

deduped as (
    select
        *,
        row_number() over (
            partition by transaction_id
            order by loaded_at desc
        ) as rn
    from source
),

valid as (
    select *
    from deduped
    where rn = 1
      and customer_id is not null
      and btrim(customer_id) <> ''
      and amount ~ '^[0-9]+(\.[0-9]+)?$'
      and transaction_ts ~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}'
)

select
    transaction_id,
    customer_id::integer as customer_id,
    merchant_id::integer as merchant_id,
    merchant_name,
    category,
    amount::numeric(12, 2) as amount,
    currency,
    transaction_ts::timestamp as transaction_ts,
    status,
    source_file,
    loaded_at
from valid