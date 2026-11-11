
with recursive category_hierarchy as (
    select
        category_id,
        parent_category_id,
        category_name,
        null::text as parent_category_name,
        category_name as root_category_name
    from {{ ref('stg_shop__product_categories') }}
    where parent_category_id is null

    union all

    select
        child.category_id,
        child.parent_category_id,
        child.category_name,
        parent.category_name as parent_category_name,
        parent.root_category_name
    from {{ ref('stg_shop__product_categories') }} as child
    join category_hierarchy as parent
        on child.parent_category_id = parent.category_id
)

select
    category_id,
    parent_category_id,
    category_name,
    parent_category_name,
    root_category_name
from category_hierarchy