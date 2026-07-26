-- The 2e invariant, re-asserted in SQL so it holds on both sides of the stack:
-- an alert's window cannot be wider than the window its rule looks at. Spark
-- groups matches into episodes; if that ever regressed, the marts would quietly
-- publish month-wide "24-hour patterns" to analysts.
--
-- Bounds mirror config/detection.yaml. R3 is judged per day and a spike can run
-- across consecutive days, so it is allowed a wider ceiling than the others.
with bounds(rule_id, max_hours) as (
    values ('R1_structuring', 24.0),
           ('R2_layering', 1.0),
           ('R3_velocity', 72.0),
           ('R4_draining', 0.1)
)
select a.account_id, a.rule_id, a.window_hours, b.max_hours
from {{ ref('stg_alerts') }} a
join bounds b using (rule_id)
where a.window_hours > b.max_hours
