# Quality gates & quarantine

## The idea

Between Bronze and Silver, every row passes through named checks, and each
row lands in exactly one of two places: **Silver** (clean, typed, masked) or
**quarantine** (failed, kept raw, tagged with why). Nothing is dropped, so
the reconciliation identity `bronze = silver + quarantine` is always
checkable — a pipeline that deletes bad rows can't prove it didn't lose
good ones.

## In this repo

`src/pipeline/silver.py` — the checks live in `_failure_reasons`, one per
corruption type the generator injects:

| Check | Catches | Corruption it was built against |
|---|---|---|
| `required_null` | missing mandatory fields (type-aware: `orig` may be null only for CASH_IN, `dest` only for CASH_OUT) | `null_fields` |
| `cast:<col>` | value present but untypeable | (robustness; generator emits castable values) |
| `nonpositive_amount` | amount ≤ 0 | `nonpositive_amount` |
| `future_timestamp` | event date after the batch's processing date | `future_timestamp` |
| `unknown_account` | account id absent from the dimension (broadcast join) | `unknown_account` |
| `balance_break` | before/after doesn't tie out with amount | `balance_break` |
| `duplicate_txn` | repeated `txn_id` in this batch or the previous `DEDUP_LOOKBACK_DAYS` days; first row kept, replays rejected | `duplicate_txn` |

A row can fail several checks — `failure_reason` joins them all with `;`
(e.g. a flipped-negative amount also breaks the balance tie-out). Quarantine
keeps the **raw strings**, not typed values: the bad value is evidence.

The test suite proves the gates exactly, because the generator logs every
row it damaged: 100% of corrupted rows quarantined with the matching
reason, 0 clean rows quarantined, all injected-scenario rows reach Silver
(`tests/pipeline/test_silver.py`).

## The same idea in other tribes' vocabulary

- **Dead-letter queue (DLQ)** — messaging/streaming systems (Kafka, SQS):
  a message that repeatedly fails processing is shunted to a side queue.
  Say "DLQ" to a streaming engineer and they picture exactly this table.
- **Reject/error tables, bad files** — classic ETL tools and banking batch
  shops ("the reject file").
- **Rescued data** — Databricks' softer in-row variant: the malformed value
  is preserved in a `_rescued_data` column instead of the row diverting.
- **Exception processing** — the bank-operations term for the human
  workflow that reviews the queue each morning.

## Pitfalls

- Checks that fail the whole job instead of routing rows. Structural
  problems (wrong columns) *should* fail the batch — that's Bronze's gate —
  but a single bad row failing a million-row batch is an availability bug.
- One boolean "is_valid" instead of named reasons. The reason string is
  what makes quarantine auditable, replayable, and testable per check.
- Quarantining the *typed* row. Casting may have destroyed the evidence
  ("banana" → null) — quarantine must hold the bytes as they arrived.
