# Roadmap

Living milestone tracker. Rule: any PR that completes, adds, or reshapes a
milestone updates this file in the same PR — docs move with code.

## Phase 0 — Synthetic data generator ✅ (PR #1)

- [x] Design doc (`docs/datagen_design.md`)
- [x] Strategy/registry architecture, named RNG streams, byte-identical reproducibility
- [x] 4 personas (salaried worker, small merchant, casual user, dormant mule)
- [x] KYC customer dimension (Faker PII, 1–3 accounts per customer)
- [x] 4 AML scenarios (structuring, layering, velocity burst, draining) + sealed ground-truth labels
- [x] 6 corruption types + corruption log (null fields, nonpositive amount, future timestamp, unknown account, balance break, duplicate txn)
- [x] Ledger with consistent balances; self-funding scenario rule
- [x] Daily batch writer + dimension tables + ground-truth answer key
- [x] CI (ruff lint/format + pytest + datagen smoke run), pre-commit hooks

## Phase 1 — Core pipeline (PySpark + Delta)

- [ ] Bronze ingest: batch loader, audit columns (`batch_id`, `source_file`, `ingested_at`), schema enforcement
- [ ] Quality gates between layers (hard-fail vs soft-warn checks)
- [ ] Quarantine: rejected records with `failure_reason` — every corruption type caught by its matching check
- [ ] Silver: dedup, type casting, PII masking (salted SHA-256; crypto-grade salt), PII registry
- [ ] Gold: the four detection rules (R1 structuring, R2 layering, R3 velocity, R4 draining)
- [ ] Reconciliation: row counts + amount sums tie out Bronze → Silver → Gold + quarantine
- [ ] Evaluation: rule precision/recall against `ground_truth/labels.csv`; corruption→quarantine tie-out
- [ ] SAR candidates output table

## Phase 2 — Orchestration & governance

- [ ] Airflow DAG: ingest → validate → transform → detect → reconcile
- [ ] `docs/governance.md`: PII policy, quarantine policy, access tiers, retention
- [ ] `docs/aml_rules.md`: per-rule definition, logic, threshold rationale, false-positive discussion
- [ ] Batch lineage log
- [ ] Delta time travel demo (point-in-time reconstruction)

## Phase 3 — Serving & performance

- [ ] dbt project over DuckDB (`dbt-duckdb`): staging models over Gold Delta/Parquet, analyst marts (SAR candidate summaries, alerts per rule per day, account risk rollups)
- [ ] dbt tests on marts + `dbt docs` lineage graph
- [ ] Analyst query notebook
- [ ] `docs/performance.md`: broadcast vs shuffle join, salting skewed merchants, partitioning, native-vs-UDF masking benchmark
- [ ] Data profiling notebook

## Backlog (unscheduled)

- [ ] "Bad file day" writer-level corruption (truncated/garbled batch files)
- [ ] Stable per-account salary amounts
- [ ] Cross-account structuring scenario (spread over one customer's accounts) + matching detection
- [ ] `datagen.dev.yaml` / `datagen.full.yaml` / `datagen.stress.yaml` profiles
