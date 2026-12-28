with source as (
    select * from {{ source('bronze', 'raw_customers') }}
)

select
    customer_id::integer as customer_id,
    full_name,
    city,
    segment,
    updated_at::date as updated_at,
    source_file,
    loaded_at
from source
where customer_id is not null
  and btrim(customer_id) <> ''