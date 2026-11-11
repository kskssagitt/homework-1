{{ config(
    materialized='incremental',
    unique_key='order_item_id',
    incremental_strategy='delete+insert',
    distributed_by='order_id',
    orientation='column'
) }}

select
    items.order_item_id,
    items.order_id,
    items.product_id,
    orders.customer_id,
    orders.order_date,
    items.quantity,
    items.unit_price,
    items.discount_amount,
    items.line_amount,
    orders.is_confirmed
from {{ ref('stg_shop__order_items') }} as items
join {{ ref('fct_orders') }} as orders
    on items.order_id = orders.order_id

{% if is_incremental() %}
where items.order_id >= (
    select max(order_id)
    from {{ this }}
)
{% endif %}
