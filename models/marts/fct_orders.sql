{{ config(distributed_by='order_id') }}
-- Задание 4. Факт заказов: одна строка — один заказ. Тестовые заказы в витрину не попадают.
-- Материализация — table (задана для папки marts в dbt_project.yml).

with item_counts as (
    select
        order_id,
        count(distinct product_id) as items_count
    from {{ ref('stg_shop__order_items') }}
    group by order_id
)

select
    orders.order_id,
    orders.customer_id,
    orders.order_date,
    orders.ordered_at,
    orders.order_status,
    orders.order_amount,
    coalesce(item_counts.items_count, 0) as items_count,
    orders.paid_amount,
    orders.refunded_amount,
    orders.net_paid_amount,
    orders.successful_payments_count,
    orders.first_paid_at,
    orders.is_confirmed
from {{ ref('int_orders_with_payments') }} as orders
left join item_counts
    on orders.order_id = item_counts.order_id
where not orders.is_test_order
