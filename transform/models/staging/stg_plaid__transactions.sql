-- Current state of every transaction: the latest event wins, and a transaction whose
-- latest event is a removal is gone. Removed records carry only an ID, so the fields
-- come from the latest added/modified event.
with latest as (
    select
        transaction_id,
        max(event_seq) as last_seq,
        max(event_seq) filter (where change_type <> 'removed') as last_data_seq
    from {{ ref('stg_plaid__transaction_events') }}
    group by transaction_id
)

select
    e.transaction_id,
    e.account_id,
    e.amount,
    e.currency,
    e.posted_date,
    e.authorized_date,
    -- The day you made the purchase; Plaid's `date` is when it posted (0-3 days later).
    coalesce(e.authorized_date, e.posted_date) as purchase_date,
    e.authorized_at,
    e.description,
    e.merchant_name,
    e.merchant_entity_id,
    e.is_pending,
    e.pending_transaction_id,
    e.payment_channel,
    e.pfc_primary,
    e.pfc_detailed,
    e.pfc_confidence_level
from latest
join {{ ref('stg_plaid__transaction_events') }} as e
    on e.transaction_id = latest.transaction_id and e.event_seq = latest.last_data_seq
where latest.last_seq = latest.last_data_seq  -- latest event isn't a removal
