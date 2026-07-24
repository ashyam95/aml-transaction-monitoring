# Idempotency — safe re-runs

## The idea

An operation is *idempotent* if running it twice has the same effect as
running it once. In data pipelines this is not a nicety — it's the property
that makes operations survivable. Jobs get retried by schedulers, re-run by
humans after partial failures, and backfilled months later. A non-idempotent
ingest (plain append) silently **duplicates data on every retry**, and the
duplicates poison every downstream count and sum.

## In this repo

`src/pipeline/bronze.py` writes each batch with:

```python
df.write.format("delta")
  .mode("overwrite")
  .option("replaceWhere", f"batch_id = '{batch_id}'")
  .partitionBy("batch_id")
```

The table is partitioned by `batch_id`, and `replaceWhere` scopes the
overwrite to *that batch's partition only*: re-ingesting `batch_2026-01-05`
replaces the 2026-01-05 data and touches nothing else. Run it once or ten
times — same result. The test `test_reingest_same_batch_is_idempotent`
pins this behavior.

This works because Delta's overwrite is transactional (see
[storage-compute-query.md](storage-compute-query.md)): the replacement is
atomic, so a crash mid-write can't leave the partition half-old, half-new.

## The general pattern

Idempotency almost always comes from writing to a **deterministic address**
derived from the input — a partition keyed by batch/date, a primary key
merged on, a file named by content hash — rather than "append to the end."
The datagen side has the same property from a different mechanism: a fixed
seed makes generation a pure function of config, so re-running produces
byte-identical output (see
[reproducibility-and-rng.md](reproducibility-and-rng.md)).

## Pitfalls

- `mode("append")` for ingest. It's the default instinct and it is wrong
  for anything a scheduler might retry.
- Idempotency at one layer only. If Bronze re-ingest is safe but Silver
  blindly appends whatever Bronze has, the retry problem just moved
  downstream — every layer needs its own idempotent write discipline.
