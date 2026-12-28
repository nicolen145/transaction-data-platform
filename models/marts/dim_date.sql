with bounds as (
    select
        min(transaction_ts)::date as start_date,
        max(transaction_ts)::date as end_date
    from {{ ref('stg_transactions') }}
),

dates as (
    select generate_series(start_date, end_date, interval '1 day')::date as date_day
    from bounds
)

select
    date_day,
    extract(year from date_day)::integer as year,
    extract(month from date_day)::integer as month,
    extract(day from date_day)::integer as day,
    extract(isodow from date_day)::integer as day_of_week,
    extract(isodow from date_day) in (6, 7) as is_weekend
from dates