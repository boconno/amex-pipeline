select
    row_number() over (order by priority, length(pattern) desc, pattern) as rule_id,
    priority,
    match_field,
    lower(pattern) as pattern,
    category,
    canonical_merchant
from {{ source('labels', 'category_rules') }}
