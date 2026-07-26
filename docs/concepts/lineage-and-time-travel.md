# Lineage & time travel

Two questions that sound similar and are answered by completely different
machinery:

- **Lineage** — where did this data come from, and what does it feed?
- **Time travel** — what did this table look like at an earlier point?

This repo builds a working answer to both, at one specific level of detail.
Being precise about *which* level is most of the value here, because "lineage"
is used loosely enough to mean four different things.

## Lineage has granularities

| Level | Answers | Typical consumer |
|---|---|---|
| **Run / version provenance** | Which run, at what time, produced version 7 of this table, from which inputs? | Ops, audit, incident response |
| **Table / dataset** | `gold.sar_candidates` ← `silver.transactions` ← `bronze.transactions` | Impact analysis: "if I change this table, what breaks?" |
| **Column / field** | `sar.evidence.total_amount` ← `silver.amount` ← `bronze.amount` (cast) | Regulatory: "where does this customer's DOB flow?" |
| **Row / record** | This alert traces to these 14 specific transactions | Rare and expensive; regulated domains only (Delta's Row Tracking exists for it) |

**This repo implements the first level**, and gets the second for free by
naming the tables in it. When someone says "column-level lineage", they mean
the third — and that is *not* what `ops.lineage` gives you.

## How lineage is captured in practice

Nobody hand-maintains a lineage graph at scale. Four mechanisms, roughly in
order of industry usage:

**1. Query-log parsing.** The warehouse already recorded every SQL statement it
ran, so parse the AST and resolve it against the catalog. Snowflake's
`ACCESS_HISTORY` emits column-level detail natively; BigQuery's Data Lineage
API captures SQL jobs automatically. DataHub, OpenMetadata, Atlan, Alation and
the observability vendors all ingest from here. Free and retroactive — and it
only sees transformations that were written as SQL.

**2. Runtime instrumentation (OpenLineage).** The vendor-neutral standard, and
the answer for non-SQL compute. A listener attaches to the engine and emits
run events with inputs, outputs, and column-level facets. The Spark integration
reads the **analyzed logical plan** — which is the only way to get column
lineage out of DataFrame code, since there is no SQL text to parse. Airflow
ships a first-party OpenLineage provider; Marquez is the reference backend.

**3. Framework metadata.** dbt's `manifest.json` gives model-level lineage free
from `ref()`; column-level requires parsing the compiled SQL (dbt Cloud does
it, dbt-core doesn't; sqlglot-based tools fill the gap). SQLMesh does
column-level natively.

**4. Table-format commit metadata.** Delta's `commitInfo`/`userMetadata`,
Iceberg's snapshot summaries. This is what ties a *logical job run* to the
*physical bytes* it produced — the glue the other three mechanisms need in
order to point at something concrete.

And every managed catalog — Purview, DataHub, BigQuery's lineage API — also
exposes a **manual lineage endpoint**, precisely because black-box jobs exist
that no parser can see into. Declared lineage isn't a hack; it's the
documented fallback.

## What this repo builds

Mechanism 4, by hand, in [`src/pipeline/lineage.py`](../../src/pipeline/lineage.py).

Every write stamps a JSON blob into the Delta commit via the `userMetadata`
write option:

```python
stamp(writer, run_log, "bronze_ingest", batch_id=batch_id, source_file=source.name).save(path)
# lands in the transaction log as: {"run_id": ..., "stage": "bronze_ingest", ...}
```

`build_lineage()` then reads `DESCRIBE HISTORY` for every table, parses those
stamps, and derives `ops.lineage` — one row per commit, with `run_id`, stage,
batch, source file, and `numOutputRows` from the commit metrics.

Three properties make this worth doing rather than keeping a side-car table:

- **It travels with the data.** Copy the table directory and its history comes
  along. A side-car lineage database in another system can be out of sync, or
  simply absent, at the moment you need it.
- **It cannot be forged after the fact by accident.** The stamp is written in
  the same atomic commit as the data. There is no window where the rows exist
  and the provenance doesn't.
- **It is derived, not maintained.** `ops.lineage` is rebuilt from scratch on
  every run. Nothing to reconcile, nothing to drift — the same reasoning as the
  [generated data dictionary](data-governance.md).

One identity spans logs and storage: `RunLog` carries a `run_id` that tags
every JSONL event *and* every Delta commit that run makes. Under Airflow, the
DAG passes Airflow's own `run_id` through, so a commit in the transaction log
points back at a specific, clickable DAG run.

What it deliberately does **not** do: column-level lineage. Doing that properly
over DataFrame code means walking Spark's logical plan, which is what
OpenLineage's Spark integration spends thousands of lines on. The honest
options are to run that integration, or to wait for the dbt layer where SQL
makes parsing tractable.

## Column lineage arrives with SQL (Phase 3a)

The note above said column-level lineage over DataFrame code needs Spark's
logical plan walked, and that the honest options were to run OpenLineage or to
wait for a SQL layer. The SQL layer now exists.

dbt gives **model-level** lineage for free: every `{{ ref('stg_alerts') }}` is a
recorded edge, and `target/manifest.json` is the graph — `dbt docs` renders it,
and `tests/dbt/test_marts.py` asserts every mart has at least one upstream
parent, because a mart with no parents is a copy-paste error.

Column-level lineage is one step further and is *parseable* here in a way it
never was in Spark: the models are SQL text, so a tool can resolve
`alerts_daily.alerts` back to `stg_alerts.account_id` through the AST. dbt Cloud
does this; `sqlglot`-based tools do it on dbt-core projects; SQLMesh does it
natively. What makes it tractable is not dbt — it is SQL.

So the repo now spans the two halves honestly:

| Layer | Lineage available | How |
|---|---|---|
| Spark → Delta | run/version provenance | `userMetadata` stamped per commit, derived into `ops.lineage` |
| dbt → marts | model-level, column-level parseable | `manifest.json` from `ref()`; SQL text an AST parser can resolve |

The gap that remains is *stitching* the two into one graph — the job a catalog
(Unity Catalog, DataHub, OpenMetadata) exists to do, and the reason the backlog
item for the OpenLineage Spark integration is still worth doing: it would emit
both halves in one format.

## Time travel

Delta tables are not edited in place. Every write appends a new version to the
transaction log, and the "current" table is just the newest version's file
list. So reading an old version is not a restore from backup — it is asking the
log which files constituted the table at that point, and reading exactly those.

```python
read_as_of(spark, path, version=0)             # by version
read_as_of(spark, path, timestamp=committed_at)  # by wall clock
```

The demo — [`src/pipeline/timetravel.py`](../../src/pipeline/timetravel.py),
run with `make timetravel` — asks the investigator's question: *what did the
alert queue look like when the analyst reviewed it?* It prints the commit
history with each commit's provenance, then reconstructs the earliest version
and diffs the alert counts against now.

**Why this matters for AML specifically.** Detection reruns over full Silver
history on every run, so the SAR candidate list changes as new data arrives. A
decision made on Tuesday was made against Tuesday's list. Without versioning
you cannot reproduce it — and "why did you not escalate this?" is precisely the
question a regulator asks months later.

### What breaks it

- **`VACUUM`.** Time travel works only while the underlying files survive.
  `VACUUM` deletes files no longer referenced by the current version, past a
  retention interval (7 days by default). After that, old versions still appear
  in history but fail to read. This is the deliberate policy knob discussed in
  [governance §6](../governance.md) — and the mechanism by which erasure
  obligations get satisfied.
- **Log retention.** Delta checkpoints and expires log entries
  (`delta.logRetentionDuration`, 30 days by default) independently of file
  retention. Both have to be long enough for the horizon you promise.
- **Schema evolution.** Reading an old version gives you the *old* schema.
  Code that assumes today's columns will break on it — worth knowing before you
  point a dashboard at `versionAsOf`.

### Three things it is often confused with

- **Backups.** Time travel is not disaster recovery: it lives inside the same
  storage as the table. Delete the directory and both are gone.
- **SCD Type 2.** Slowly-changing dimensions model history *in the data* —
  `valid_from`/`valid_to` columns you can join against. Time travel models
  history *of the table*. You cannot join across time-travelled versions
  efficiently, and you should not try; if history is part of the business
  question, model it in the rows.
- **As-of joins.** "The exchange rate as of the transaction timestamp" is a
  query pattern over event-time data, not a storage feature.

## Pitfalls worth knowing

- **A run identity that isn't shared is worthless.** If each stage invents its
  own id, nothing joins. The single `run_id` threaded through every stage is the
  whole point — the fix here was to give `RunLog` the identity and pass it down.
- **`operationMetrics` is best-effort.** `numOutputRows` is present for most
  writes but not guaranteed for every operation type. Treat it as informative,
  not as a control total — that job belongs to
  [reconciliation](reconciliation-and-evaluation.md), which counts the rows
  itself.
- **Provenance is not attribution.** These commits record *what* ran, never
  *who* ran it. Real audit needs an authenticated principal, which is the same
  gap called out in [governance §5 and §7](../governance.md).
- **Retention is a promise you have to fund.** Saying "we can reconstruct any
  report from the last 90 days" means paying to store 90 days of superseded
  files. The horizon is a cost decision as much as a policy one.
