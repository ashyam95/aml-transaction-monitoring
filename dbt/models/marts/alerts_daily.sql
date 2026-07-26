-- Alert volume per rule per day: the first thing an AML team looks at, and the
-- series that shows a threshold change landing.
select
    alert_date,
    rule_id,
    count(*)                        as alerts,
    count(distinct account_id)      as accounts,
    round(avg(window_hours), 2)     as avg_window_hours,
    round(max(window_hours), 2)     as max_window_hours
from {{ ref('stg_alerts') }}
group by 1, 2
