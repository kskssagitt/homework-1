{{ config(distributed_replicated=true) }}

with date_range as (
    select
        min(order_date) as min_date,
        max(order_date) as max_date
    from {{ ref('stg_shop__orders') }}
)

select
    date_day::date as date_day,
    extract(year from date_day)::int as year,
    extract(quarter from date_day)::int as quarter,
    extract(month from date_day)::int as month,
    extract(isodow from date_day)::int as day_of_week,
    extract(isodow from date_day) in (6, 7) as is_weekend
from date_range
cross join generate_series(
    min_date,
    max_date,
    interval '1 day'
) as dates(date_day)
