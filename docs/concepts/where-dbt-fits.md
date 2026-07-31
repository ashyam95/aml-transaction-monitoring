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

## What this project actually built (Phase 3a)

The division of labour above is now real rather than planned:

```
Spark ──► Delta tables ──► DuckDB reads them in place ──► dbt models ──► marts
          (data/lake/**)     delta_scan()                  4 staging + 4 marts
```

**No export step.** DuckDB's `delta` extension reads the Delta tables directly,
so sources point at `data/lake/**` and the marts always reflect the current
table version. Scanning and aggregating all 50k Silver rows takes ~0.02s, and a
batch-filtered count ~0.01s — at this size the Delta log read dominates, not
the data.
The alternative — exporting Gold to parquet for dbt to read — would add a copy
that can go stale and a step that can fail silently.

**Four staging views, four mart tables.** Staging stays views because it is thin
renames and casts; materialising it would copy the lake into DuckDB for nothing.
Marts are tables because analysts query them repeatedly.

| Mart | Question it answers |
|---|---|
| `alerts_daily` | How many alerts per rule per day? (the series that shows a threshold change landing) |
| `sar_candidates_enriched` | What does an investigator need to triage this alert? |
| `account_risk` | Which accounts trip *several distinct rules* — a stronger signal than one rule repeatedly |
| `data_quality_daily` | Which checks are rejecting rows, and how many? |

**Where the PII promise came due.** The registry always said account identifiers
must be masked "before any analyst-facing copy exists". Marts *are* that copy,
so Phase 3a added `silver.accounts` — published by Spark with `account_number`
and `name` hashed via the same registry-driven masking. The marts carry region
and persona (behavioural, not identifying) and never see an identifier.

## Who runs dbt, and the bug that answered it (Phase 3d)

For a while, nobody did. The marts were built by `make dbt`, typed by hand,
while Airflow orchestrated everything upstream of them. Two paths to the same
lake, and only one of them scheduled.

That is not a tidiness complaint — the paths had already diverged. dbt declares
`silver.accounts` as a source. The CLI (`python -m pipeline`) writes it. **The
DAG never did.** So an orchestrated lake was missing a table the marts require,
and nobody found out, because the only thing that read it was a command run by
hand against a lake built by the *other* path.

Note the two ways that fails, because the second is worse. On a fresh lake the
mart build errors on a missing table — loud, obvious. On a lake where someone
had once run the CLI, it succeeds and serves **whatever `silver.accounts` held
when that person last ran it**. Stale numbers, no error, no signal.

The fix is a `build_marts` task in the DAG, plus the `publish_accounts` task
that was missing. The guard against it recurring is a test asserting that
**every source dbt declares is a table the DAG writes** — derived by parsing
`sources.yml` and comparing against a `WRITTEN_TABLES` constant in the DAG, so
adding a source without a producer fails in CI rather than in a mart.

**Design choices worth naming:**

- **Full rebuild every run**, like detection. The marts aggregate all history,
  so an incremental build would need state; an idempotent overwrite makes a
  retry free. During a 30-day backfill that is 30 rebuilds, which is wasteful
  and correct — the same trade detection already makes.
- **`dbt build`, not `dbt run`.** `build` runs the models *and* their tests, so
  a contract violation or a broken relationship fails the task instead of
  reaching a dashboard.
- **A separate interpreter — and not by choice.** The plan was to call
  `dbtRunner` in-process, with a note that production would isolate it. The
  image would not build:

  ```
  Airflow 3.3 constraints:  isodate==0.7.2   pathspec==1.1.1
  dbt-common requires:      isodate<0.7      pathspec<1.1
  ```

  `ResolutionImpossible`. No version of dbt-core installs beside Airflow 3.3 —
  not a newer one, not an older one. So dbt gets its own virtualenv in the
  image (`/opt/dbt-venv`), and the task shells out to it via `AML_DBT_PYTHON`.

  This is worth dwelling on, because it explains a category of tooling rather
  than one config line. **Airflow ships `PythonVirtualenvOperator` and
  `ExternalPythonOperator`, and Astronomer maintains Cosmos, largely because
  orchestrators and the tools they orchestrate have irreconcilable dependency
  trees.** Airflow depends on a large, tightly-pinned surface; so does dbt; they
  overlap and disagree. Every mature answer — separate venv, separate container,
  `KubernetesPodOperator`, a dbt Cloud API call — is the same answer: *do not
  put them in one environment.* The naive version doesn't degrade gracefully,
  it fails at `pip install`, which is at least an honest failure.
- **Marts do not gate lineage.** dbt writes DuckDB; `ops.lineage` reads Delta
  commit logs. Chaining them would serialise two independent things and make a
  dbt failure look like a lineage failure.

## Two catalogs, and why that is fine

The repo now generates documentation twice, from different sources:

- `docs/data_dictionary.md` — generated from the schema contract, PII registry,
  and pipeline constants. Describes what **Spark** writes.
- `dbt docs` — generated from dbt's `manifest.json`. Describes what **dbt**
  models, with a lineage graph.

They do not compete, because they document different layers, and each is
derived from its own layer's metadata rather than hand-written. That is exactly
how a real stack looks: a platform catalog over storage, plus the transformation
tool's own docs, stitched at the catalog layer if you run one.

## Custom generic tests instead of dbt_utils

`macros/generic_tests.sql` defines `positive` and `unique_combination` — the two
assertions the marts needed beyond dbt's four built-ins (`unique`, `not_null`,
`accepted_values`, `relationships`). Pulling in `dbt_utils` for two tests would
add a package dependency, a `dbt deps` step, and a version to track. A generic
test is just a query that returns offending rows; writing them makes that
obvious in a way importing them does not.
