# Storage format vs compute engine vs query interface

## The idea

Three separate decisions that beginners often blur into one "database":

- **Storage format** — how bytes live on disk: Delta Lake here (parquet
  files + a transaction log).
- **Compute engine** — what processes the data: Spark here.
- **Query interface** — how consumers ask questions: DuckDB (Phase 3) for
  analysts, without Spark involved at all.

Because storage is an open format on disk, *multiple engines can share the
same data*. Spark builds the Bronze/Silver/Gold tables; DuckDB later points
at the very same Gold files and serves analyst SQL. Neither owns the data.
This is the same separation that lets real organizations run Spark, Trino,
and a warehouse over one data lake — and it's why "should we use Spark or
DuckDB?" is usually a false choice: they can be different doorways into the
same building.

## What Delta adds over plain parquet

Parquet alone is just columnar files in a directory. Delta wraps parquet
with a transaction log (`_delta_log/`) that provides:

- **ACID writes** — a failed job can't leave a half-written table.
- **Schema enforcement** — writes are validated against the logged schema
  (see [schema-enforcement.md](schema-enforcement.md)).
- **Time travel** — read the table as it was at any earlier version; in a
  regulated context this is point-in-time reconstruction, a requirement,
  not a luxury.
- **Safe partition replacement** — the basis of our idempotent re-ingest
  (see [idempotency.md](idempotency.md)).

## In this repo

- `src/pipeline/session.py` — one SparkSession configured for Delta.
- `src/pipeline/bronze.py` — Spark writing Delta.
- Phase 3 adds dbt/DuckDB reading the same Gold output.

## Pitfall

Assuming the engine that wrote data must be the engine that reads it. At
6M rows, DuckDB alone could handle this workload — Spark is here to
demonstrate distributed patterns (window functions at scale, skew
handling), and the serving layer proves the storage/compute separation by
reading Spark's output without Spark.
