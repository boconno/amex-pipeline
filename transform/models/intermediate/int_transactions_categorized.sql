-- One row per real purchase, payment or refund, with your category.
--
-- Category precedence (category_source says which one applied):
--   1. rule            your rules (lowest priority number wins, then the longest pattern)
--   2. plaid_detailed  Plaid's detailed personal_finance_category, mapped to yours
--   3. keyword         generic whole-word hints (reference.category_keyword_hints) in the
--                      merchant name or statement text, e.g. "sunoco" -> gas; longest wins
--   4. plaid_detailed  a *vague* detailed code (Plaid's catch-alls such as
--                      GENERAL_MERCHANDISE_OTHER_GENERAL_MERCHANDISE, marked vague in
--                      pfc_category_map): used only when no keyword matched
--   5. plaid_primary   Plaid's primary category, mapped to yours (a coarse guess, for
--                      detailed codes the map doesn't know yet)
--   6. none            uncategorized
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
    select
        pfc_code,
        category,
        -- A code mapped to uncategorized is vague by definition.
        coalesce(vague, false) or category = 'uncategorized' as is_vague
    from {{ ref('pfc_category_map') }}
),

-- Lowercase, and turn every run of punctuation or spaces into one space, so hints match
-- whole words only: "mobil" matches "MOBIL 0123" but not "T-MOBILE".
keyword_hints as (
    select
        ' ' || trim(regexp_replace(lower(pattern), '[^a-z0-9&]+', ' ', 'g')) || ' ' as needle,
        category
    from {{ ref('category_keyword_hints') }}
),

keyword_matches as (
    select
        t.transaction_id,
        k.category,
        row_number() over (
            partition by t.transaction_id order by length(k.needle) desc, k.needle
        ) as match_rank
    from txns as t
    join keyword_hints as k
        on contains(
            ' ' || regexp_replace(
                lower(coalesce(t.merchant_name, '') || ' ' || coalesce(t.description, '')),
                '[^a-z0-9&]+', ' ', 'g'
            ) || ' ',
            k.needle
        )
),

best_keyword as (
    select * from keyword_matches where match_rank = 1
),

categorized as (
    select
        t.*,
        case
            when br.category is not null then br.category
            when d.category is not null and not d.is_vague then d.category
            when bk.category is not null then bk.category
            when d.category is not null then d.category
            when p.category is not null then p.category
            else 'uncategorized'
        end as category,
        case
            when br.category is not null then 'rule'
            when d.category is not null and not d.is_vague then 'plaid_detailed'
            when bk.category is not null then 'keyword'
            when d.category is not null then 'plaid_detailed'
            when p.category is not null then 'plaid_primary'
            else 'none'
        end as category_source,
        br.rule_id as matched_rule_id,
        br.canonical_merchant
    from txns as t
    left join best_rule as br on br.transaction_id = t.transaction_id
    left join best_keyword as bk on bk.transaction_id = t.transaction_id
    left join pfc_map as d on d.pfc_code = t.pfc_detailed
    left join pfc_map as p on p.pfc_code = t.pfc_primary
)

select
    c.*,
    sc.category_group,
    sc.is_spend
from categorized as c
left join {{ ref('spend_categories') }} as sc on sc.category = c.category
