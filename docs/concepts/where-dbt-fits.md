# Where dbt fits — and why this stack has both Spark and dbt

## The idea

dbt is a **SQL transformation framework for inside a warehouse**: you write
`SELECT` statements, dbt wires them into a dependency graph, materializes
them as tables/views, runs data tests, and generates docs and lineage. It
is the "T" of ELT. It moves no data, and it wants logic expressed as SQL.

Spark is a general distributed **compute engine**: row-level control,
arbitrary code, and hand-tunable execution (joins, partitioning, skew
handling).

They are not competitors — they sit at different altitudes, and the
standard division of labor in real teams is exactly the one this project
uses:

| Work | Tool | Why |
|---|---|---|
| Ingest, quarantine routing, PII masking, windowed detection rules, performance tuning | PySpark | Row-level control; the quarantine pattern (route failures, don't just detect them) is imperative; the Spark UI / skew / broadcast-join work *is* the point |
| Analyst marts over Gold: summaries, rollups, tests, docs (Phase 3) | dbt over DuckDB | Pure SQL modeling — dbt's sweet spot; free lineage graph and docs |

## "Does dbt work with Spark?"

Yes — `dbt-spark` exists (and `dbt-databricks` is the polished commercial
variant). We don't use it here because (a) against a local non-Databricks
Spark it needs a Thrift server or its least-mature "session" mode, and
(b) dbt's value is *abstracting execution away*, which would hide exactly
the Spark-level skills this project demonstrates. Python models in dbt are
only well-supported on Databricks/Snowflake/BigQuery.

`dbt-duckdb`, by contrast, is a first-class adapter and the de-facto
standard for local analytics stacks — which is where our marts live.

## The connective tissue

Both tools read/write the same open storage (see
[storage-compute-query.md](storage-compute-query.md)): Spark writes Gold
as Delta/parquet on disk; dbt+DuckDB model on top of those same files.
Neither owns the data.

## Pitfall

Forcing everything into one tool. All-dbt means contorting quarantine
routing and window-heavy detection logic into SQL and losing the
performance narrative; all-Spark means hand-writing the mart layer,
tests, and docs that dbt generates for free. The seam between them —
"row-level control below, SQL modeling above" — is the actual lesson.
