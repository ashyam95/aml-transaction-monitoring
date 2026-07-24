# Medallion architecture (Bronze → Silver → Gold)

## The idea

Data flows through layers of increasing refinement, and each layer has a
*contract* about what has and hasn't been done to the data yet:

- **Bronze** — raw, exactly as received, plus audit metadata. The permanent
  record of "what the source actually sent us."
- **Silver** — validated, typed, deduplicated, PII-masked. The trustworthy
  general-purpose layer.
- **Gold** — business-level outputs: here, AML detections and SAR candidates.

The point is not the names — it's that **each transformation is attributable
and reversible**. When a regulator (or a debugging engineer) asks "why does
this row look like this?", you can walk backwards through the layers.

## In this repo

- `src/pipeline/bronze.py` — ingest with audit columns
  (`batch_id`, `source_file`, `ingested_at`) on every row.
- Silver and Gold land in Phase 1b/1c; the layer contracts are specified in
  [`docs/pipeline_design.md`](../pipeline_design.md).

## Two decisions worth understanding

**Raw fidelity in Bronze.** Bronze stores every business column as a string
and never casts. A value that fails typing (`"banana"` in an amount column)
is *evidence* of an upstream problem — casting at the door would either
crash the load or silently null it out, destroying the evidence. Typing
happens in Silver, where failures can be routed somewhere auditable.

**Quarantine, don't drop.** Invalid rows are never deleted; they land in a
quarantine table with a `failure_reason`. Row counts then always reconcile:
`bronze = silver + quarantine`. A pipeline that drops bad rows can't prove
it didn't lose good ones — a reconciliation identity is only checkable if
nothing ever vanishes.

## Pitfalls

- Doing "just a little cleanup" in Bronze. Any mutation in Bronze means you
  no longer have the raw record, and every downstream investigation dead-ends.
- Letting layers share tables or write into each other. The value is the
  one-way flow; shortcuts break lineage.
