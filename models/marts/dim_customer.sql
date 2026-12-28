with customers as (
    select * from {{ ref('stg_customers') }}
),

versioned as (
    select
        *,
        lead(updated_at) over (
            partition by customer_id
            order by updated_at
        ) as next_updated_at
    from customers
)

select
    md5(customer_id::text || '|' || updated_at::text) as customer_key,
    customer_id,
    full_name,
    city,
    segment,
    updated_at as valid_from,
    coalesce(next_updated_at - interval '1 day', date '9999-12-31')::date
        as valid_to,
    next_updated_at is null as is_current
from versioned