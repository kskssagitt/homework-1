{{ config(distributed_replicated=true) }}

with confirmed_orders as (
    select
        customer_id,
        order_id,
        first_paid_at,
        order_amount,
        row_number() over (
            partition by customer_id
            order by first_paid_at, order_id
        ) as confirmed_order_number
    from {{ ref('fct_orders') }}
    where is_confirmed
),

customer_stats as (
    select
        customer_id,
        max(order_id) filter (
            where confirmed_order_number = 1
        ) as first_confirmed_order_id,
        max(first_paid_at) filter (
            where confirmed_order_number = 1
        ) as first_confirmed_at,
        count(*) as confirmed_orders_count,
        sum(order_amount) as confirmed_revenue
    from confirmed_orders
    group by customer_id
)

select
    customers.customer_id,
    customers.registered_at,
    customers.registration_date,
    customers.city,
    customers.acquisition_channel,
    stats.first_confirmed_order_id,
    stats.first_confirmed_at,
    coalesce(stats.confirmed_orders_count, 0) as confirmed_orders_count,
    coalesce(stats.confirmed_revenue, 0) as confirmed_revenue,
    stats.customer_id is not null as is_buyer
from {{ ref('stg_shop__customers') }} as customers
left join customer_stats as stats
    on customers.customer_id = stats.customer_id
