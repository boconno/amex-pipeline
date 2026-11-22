-- Fails (one row) when uncategorized spending is more than max_share of all spending.
-- Returns only a flag, never amounts, so the failing-row count is the whole story.
{% test uncategorized_share(model, max_share=0.10) %}
with totals as (
    select
        sum(amount) filter (where is_spend and amount > 0) as spend,
        sum(amount) filter (where is_spend and amount > 0 and category = 'uncategorized')
            as uncategorized
    from {{ model }}
)
select 1 as too_much_uncategorized
from totals
where spend > 0 and uncategorized / spend > {{ max_share }}
{% endtest %}
