select
    txn_id,
    event_ts,
    cast(date_trunc('day', event_ts) as date) as event_date,
    txn_type,
    amount,
    orig_account,
    dest_account,
    channel,
    batch_id
from {{ source('lake', 'transactions') }}
