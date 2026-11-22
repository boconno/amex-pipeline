-- One row per real purchase, payment or refund, with your category.
--
-- Category precedence (category_source says which one applied):
--   1. rule            your rules (lowest priority number wins, then the longest pattern)
--   2. plaid_detailed  Plaid's detailed personal_finance_category, mapped to yours
--   3. plaid_primary   Plaid's primary category, mapped to yours
--   4. none            uncategorized
-- The classifier's predictions will slot in between 1 and 2 (phase 3).
with all_txns as (
    select * from {{ ref('stg_plaid__transactions') }}
),

-- A pending purchase is superseded once its posted version (which points back to it)
-- has arrived, even if Plaid's removal of the pending record hasn't yet.
superseded as (
    select distinct pending_transaction_id as transaction_id
    from all_txns
    where pending_transaction_id is not null
),

txns as (
    select * from all_txns
    where transaction_id not in (select transaction_id from superseded)
),

rules as (
    select * from {{ ref('stg_labels__category_rules') }}
),

rule_matches as (
    select
        t.transaction_id,
        r.rule_id,
        r.category,
        r.canonical_merchant,
        row_number() over (partition by t.transaction_id order by r.rule_id) as match_rank
    from txns as t
    join rules as r
        on contains(
            lower(case r.match_field when 'merchant_name' then t.merchant_name else t.description end),
            r.pattern
        )
),

best_rule as (
    select * from rule_matches where match_rank = 1
),

pfc_map as (
    select * from {{ ref('pfc_category_map') }}
),

categorized as (
    select
        t.*,
        coalesce(br.category, d.category, p.category, 'uncategorized') as category,
        case
            when br.category is not null then 'rule'
            when d.category is not null then 'plaid_detailed'
            when p.category is not null then 'plaid_primary'
            else 'none'
        end as category_source,
        br.rule_id as matched_rule_id,
        br.canonical_merchant
    from txns as t
    left join best_rule as br on br.transaction_id = t.transaction_id
    left join pfc_map as d on d.pfc_code = t.pfc_detailed
    left join pfc_map as p on p.pfc_code = t.pfc_primary
)

select
    c.*,
    sc.category_group,
    sc.is_spend
from categorized as c
left join {{ ref('spend_categories') }} as sc on sc.category = c.category
