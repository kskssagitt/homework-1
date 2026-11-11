{{ config(distributed_replicated=true) }}

select
    products.product_id,
    products.product_name,
    products.brand,
    categories.category_id,
    categories.category_name,
    categories.parent_category_name,
    categories.root_category_name
from {{ ref('stg_shop__products') }} as products
join {{ ref('int_product_category_hierarchy') }} as categories
    on products.category = categories.category_name