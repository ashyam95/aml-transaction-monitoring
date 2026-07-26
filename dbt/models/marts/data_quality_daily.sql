-- Quarantine volume by reason by batch date, at (batch_date, reason) grain.
-- `batch_quarantined` is a batch-level attribute repeated across that batch's
-- reason rows — the classic fan-out trap. Summing it would double-count; sum
-- `occurrences` for reason hits, or take it distinct per batch for row totals.
-- A row failing two checks contributes to two reasons but is one quarantined row.
with per_reason as (
    select batch_date, reason, count(*) as occurrences
    from {{ ref('stg_quarantine') }}
    group by 1, 2
),
per_batch as (
    select batch_date, count(distinct quarantine_row_id) as batch_quarantined
    from {{ ref('stg_quarantine') }}
    group by 1
)
select
    r.batch_date,
    r.reason,
    r.occurrences,
    b.batch_quarantined
from per_reason r
join per_batch b using (batch_date)
