-- failure_reason joins several checks with ';', so one rejected row can carry
-- several reasons. Unnesting them makes the reason a first-class column, but it
-- multiplies rows — so a stable per-row key is assigned *before* the unnest.
--
-- The key cannot be txn_id: the duplicate_txn corruption replays a row under the
-- same id, and both copies can be rejected. Counting distinct txn_id would then
-- report fewer rejected rows than the pipeline actually quarantined, and would
-- stop tying out against the reconciliation report.
with rejected as (
    select
        row_number() over (order by batch_id, txn_id) as quarantine_row_id,
        txn_id,
        batch_id,
        cast(batch_id as date) as batch_date,
        failure_reason
    from {{ source('lake', 'quarantine') }}
)
select
    quarantine_row_id,
    txn_id,
    batch_id,
    batch_date,
    failure_reason,
    unnest(str_split(failure_reason, ';')) as reason
from rejected
