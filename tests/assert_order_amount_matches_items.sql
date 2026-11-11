select
    orders.order_id,
    orders.order_amount,
    coalesce(sum(items.line_amount), 0) as items_amount
from {{ ref('fct_orders') }} as orders
left join {{ ref('fct_order_items') }} as items
    on orders.order_id = items.order_id
group by orders.order_id, orders.order_amount
having orders.order_amount <> coalesce(sum(items.line_amount), 0)
