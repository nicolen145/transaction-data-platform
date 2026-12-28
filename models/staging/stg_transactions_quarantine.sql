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
)

select
    transaction_id,
    customer_id,
    merchant_id,
    merchant_name,
    category,
    amount,
    currency,
    transaction_ts,
    status,
    source_file,
    loaded_at,
    case
        when rn > 1 then 'duplicate_transaction_id'
        when customer_id is null or btrim(customer_id) = ''
            then 'missing_customer_id'
        when amount !~ '^[0-9]+(\.[0-9]+)?$'
            then 'invalid_amount'
        when transaction_ts !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}'
            then 'invalid_transaction_ts'
    end as quarantine_reason
from deduped
where rn > 1
   or customer_id is null
   or btrim(customer_id) = ''
   or amount !~ '^[0-9]+(\.[0-9]+)?$'
   or transaction_ts !~ '^[0-9]{4}-[0-9]{2}-[0-9]{2}[ T][0-9]{2}:[0-9]{2}:[0-9]{2}'