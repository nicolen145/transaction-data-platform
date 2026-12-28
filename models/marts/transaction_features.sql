-- Feature table for the decline-risk model: one row per transaction.
with customer_stats as (
    select
        versions.customer_id,
        count(*) as customer_txn_count,
        avg(f.amount) as customer_avg_amount,
        avg(case when f.status = 'declined' then 1.0 else 0.0 end)
            as customer_decline_rate
    from {{ ref('fact_transactions') }} f
    join {{ ref('dim_customer') }} versions
        on f.customer_key = versions.customer_key
    group by versions.customer_id
)

select
    f.transaction_id,
    f.transaction_ts,
    f.amount,
    extract(hour from f.transaction_ts)::int as txn_hour,
    d.day_of_week,
    d.is_weekend,
    m.category,
    c.segment,
    s.customer_txn_count,
    s.customer_avg_amount,
    s.customer_decline_rate,
    case when f.status = 'declined' then 1 else 0 end as is_declined
from {{ ref('fact_transactions') }} f
join {{ ref('dim_customer') }} c
    on f.customer_key = c.customer_key
join {{ ref('dim_merchant') }} m
    on f.merchant_key = m.merchant_key
join {{ ref('dim_date') }} d
    on f.date_day = d.date_day
join customer_stats s
    on s.customer_id = c.customer_id