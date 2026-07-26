-- One row per alerted account: how many rules fired, how often, over what span.
-- An account tripping several distinct rules is a stronger signal than one
-- tripping the same rule repeatedly, so distinct_rules leads the ordering.
with alerts as (
    select * from {{ ref('stg_alerts') }}
),
per_account as (
    select
        account_id,
        count(*)                            as alerts,
        count(distinct rule_id)             as distinct_rules,
        min(window_start)                   as first_alert_at,
        max(window_end)                     as last_alert_at,
        list_sort(list(distinct rule_id))   as rules_fired
    from alerts
    group by 1
)
select
    p.account_id,
    acc.customer_id,
    acc.persona,
    acc.region,
    p.alerts,
    p.distinct_rules,
    p.rules_fired,
    p.first_alert_at,
    p.last_alert_at
from per_account p
left join {{ ref('stg_accounts') }} acc using (account_id)
