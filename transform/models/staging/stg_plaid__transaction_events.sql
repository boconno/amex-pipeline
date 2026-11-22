-- Typed sync events with a total order: file (sync run + page), then Plaid's own
-- order within a page (added, then modified, then removed), then position.
select
    transaction_id,
    change_type,
    file_name,
    row_number() over (
        order by
            file_name,
            case change_type when 'added' then 1 when 'modified' then 2 else 3 end,
            position
    ) as event_seq,
    account_id,
    try_cast(amount as decimal(12, 2)) as amount,
    iso_currency_code as currency,
    try_cast("date" as date) as posted_date,
    try_cast(authorized_date as date) as authorized_date,
    try_cast(authorized_datetime as timestamptz) as authorized_at,
    nullif(trim(name), '') as description,
    nullif(trim(merchant_name), '') as merchant_name,
    merchant_entity_id,
    try_cast(pending as boolean) as is_pending,
    pending_transaction_id,
    payment_channel,
    pfc_primary,
    pfc_detailed,
    pfc_confidence_level
from {{ source('plaid', 'plaid_transaction_events') }}
