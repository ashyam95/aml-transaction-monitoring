# Schema enforcement — three layers, one contract

"The schema is enforced" can mean at least three different mechanisms. Our
Bronze ingest (`src/pipeline/bronze.py`) stacks all three, driven by one
declared contract: `config/schemas/bronze_transactions.json`.

## Layer 1 — the contract gate (application-level)

Before Spark reads anything, `_validate_header` compares the CSV's header
line against the contract: exact names, **exact order**. Any mismatch raises
`SchemaViolation` and nothing is written — no partial ingest.

This is the same pattern as dbt's `contract: enforced` — which this project
now also uses, at the other end of the stack (`dbt/models/marts/marts.yml`).
It is not warehouse magic either: dbt compares the model's compiled
columns/types against your YAML at build time and fails the build. Declared
contract + tool-level comparison + hard fail, twice over. One deliberate difference: dbt doesn't
check column *order* (in SQL it's cosmetic), but we do — in a CSV, order is
load-bearing. A source that swaps two columns would corrupt every row
silently if you trusted positions.

## Layer 2 — the explicit read schema (Spark-level)

`spark.read.schema(raw_schema)` hands Spark a `StructType` built from the
contract. This disables schema *inference* — which guesses types from data
and can guess differently on different days — and dictates the DataFrame's
shape. After this line the DataFrame cannot carry a surprise column or type.

## Layer 3 — Delta's transaction log (storage-level)

A Delta table's schema lives in its `_delta_log/`, and **every write is
validated against it** — a mismatched append throws unless you explicitly
opt into evolution (`mergeSchema`/`overwriteSchema`). Plain parquet
directories have no such guard: they accept files with divergent schemas
and the mess surfaces only at read time. This is a core reason Delta beats
raw parquet for governed data. Even if Layer 1 had a bug, Delta would
refuse a write that disagrees with the table's logged schema.

## What's deliberately NOT enforced at Bronze

- **Types** (`"type": "double"` etc.) are declared but dormant at Bronze —
  it stores raw strings. They activate in Silver, where casting failures
  route to quarantine with a reason. That's *richer* than a build-time
  contract failure: the bad value is preserved as evidence.
- **Nullability** — Delta could enforce `NOT NULL` at the door, but a null
  in a required field is exactly the dirty data we want to catch and
  quarantine auditable-y in Silver. Rejecting it at write time would
  destroy the evidence trail.

One line to remember: **structure enforced at the door (fail loud, write
nothing) · types enforced in Silver (fail soft, quarantine) · Delta's log
guarding storage throughout.**

## How this looks in the wild

The pattern above is realistic *for regulated batch file feeds* — which is
what this project simulates. Production varies by context, and the
variations are worth knowing:

- **Streaming: schema registries.** In Kafka pipelines, enforcement lives
  in a Schema Registry (Avro/Protobuf) with declared *compatibility modes*
  (backward/forward/full), checked when a producer registers a new schema
  version — the gate sits at serialization, before data leaves the
  producer at all.
- **Rescue instead of reject.** Some lake platforms (e.g. Databricks Auto
  Loader) default to schema *evolution*: an unexpected column lands in a
  `_rescued_data` column and the pipeline keeps flowing, with drift
  reviewed later. Availability-over-strictness — right for high-volume
  product analytics, wrong for a regulated feed where silently absorbing
  drift is the worse failure. Choosing between fail-loud and rescue *is*
  the engineering decision.
- **Self-describing formats.** Our column-order check exists because CSV
  is positional. Production feeds migrate to parquet/avro, where the
  schema is embedded in the file and enforced at deserialization — column
  order stops mattering, and this whole class of failure disappears.
- **Evolution policy.** Mature contracts also declare how they may change
  (additive columns allowed, renames forbidden, deprecation windows).
  This repo has the contract but not yet a documented evolution policy —
  tracked in the roadmap backlog.


## The same gate at the other end (Phase 3a)

Bronze guards what *enters* the lake. The marts guard what *leaves* it: every
mart in `dbt/models/marts/marts.yml` declares `contract: enforced` with a
`data_type` per column, so renaming a column or widening a type fails the build
instead of a dashboard.

Verified by breaking it on purpose — renaming `accounts` to `account_count` in
`alerts_daily.sql` produces:

```
This model has an enforced contract that failed.
| column_name   | definition_type | contract_type | mismatch_reason     |
| account_count | BIGINT          |               | missing in contract |
```

The staging models are deliberately **not** contracted, and the distinction is
the point: a contract is a promise to consumers, and staging has exactly one
consumer each — the marts, rebuilt in the same command. Contracting them would
freeze internal shapes that should move freely with the models reading them.
Contracts belong at interfaces, not at every boundary.

That gives the project three enforcement points on one idea — declare, compare,
fail loud — at the three places where data changes hands:

| Boundary | Declared in | Enforced by |
|---|---|---|
| Source file → Bronze | `config/schemas/bronze_transactions.json` | `_validate_header` + Spark read schema |
| Bronze → Silver (nullability, types) | the same contract | `silver._required_null`, cast-to-quarantine |
| Marts → consumers | `dbt/models/marts/marts.yml` | dbt contract enforcement |
