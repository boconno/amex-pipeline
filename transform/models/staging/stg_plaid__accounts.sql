select account_id, name as account_name, mask, type as account_type, subtype as account_subtype
from {{ source('plaid', 'plaid_accounts') }}
