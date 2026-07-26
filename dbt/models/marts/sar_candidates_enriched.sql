-- Alerts with the account context an investigator needs to triage them.
-- Deliberately carries no identifier: region and persona describe behaviour,
-- the hashes confirm identity for someone who already holds the salt.
select
    a.account_id,
    a.rule_id,
    a.alert_date,
    a.window_start,
    a.window_end,
    a.window_hours,
    a.evidence,
    a.detected_at,
    acc.customer_id,
    acc.persona,
    acc.region,
    acc.opened_on,
    acc.account_number_hash
from {{ ref('stg_alerts') }} a
left join {{ ref('stg_accounts') }} acc using (account_id)
