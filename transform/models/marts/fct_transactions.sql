-- Every current transaction with its category. PRIVATE: keeps Plaid's raw description
-- and merchant name; the analysis agent reads the daily contract marts instead.
select
    transaction_id,
    account_id,
    purchase_date,
    posted_date,
    authorized_at,
    amount,
    currency,
    is_pending,
    description,
    merchant_name,
    canonical_merchant,
    category,
    category_group,
    category_source,
    matched_rule_id,
    is_spend,
    pfc_primary,
    pfc_detailed,
    pfc_confidence_level,
    payment_channel
from {{ ref('int_transactions_categorized') }}
