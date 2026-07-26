-- Alerts as analysts talk about them: one row per fired episode, with the
-- evidence JSON unpacked into a queryable shape.
select
    account_id,
    rule_id,
    window_start,
    window_end,
    cast(date_trunc('day', window_start) as date) as alert_date,
    date_diff('second', window_start, window_end) / 3600.0 as window_hours,
    evidence,
    detected_at
from {{ source('lake', 'sar_candidates') }}
