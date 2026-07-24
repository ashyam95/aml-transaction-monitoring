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

## Phase 1 — Core pipeline (PySpark + Delta) — design: `docs/pipeline_design.md`

**1a. Spark foundation + Bronze**
- [ ] Spark + Delta test harness (shared session fixture; datagen as fixture factory)
- [ ] Bronze ingest: audit columns (`batch_id`, `source_file`, `ingested_at`), raw-string fidelity
- [ ] Schema contract (`config/schemas/bronze_transactions.json`) enforced on both sides
- [ ] Idempotent re-ingest (partition replace per batch)

**1b. Quality gates + quarantine + Silver**
- [ ] One named check per corruption type; failing rows → quarantine with `failure_reason`
- [ ] Silver: type casting (failures quarantined), first-seen dedup on `txn_id`
- [ ] PII masking (salted SHA-256, crypto-grade salt via env var) + PII registry

**1c. Gold detection rules**
- [ ] R1 structuring + R3 velocity (windowed aggregations)
- [ ] R2 layering (account-graph self-join) + R4 draining (lag/lead)
- [ ] SAR candidates table; thresholds in config; `reporting_threshold` shared via `config/common.yaml` + agreement test

**1d. Reconciliation + evaluation**
- [ ] Per-batch reconciliation report (row counts + amount sums tie out)
- [ ] Evaluation harness: per-rule precision/recall vs labels; corruption→quarantine tie-out
- [ ] Acceptance criteria green in CI: zero loss, perfect quarantine, detection floor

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
- [ ] Parquet source option (`batch_format` knob + Bronze format branch): CSV-vs-parquet ingest benchmark, plus the enforcement contrast (header gate vs embedded-schema comparison) documented in concepts
- [ ] Data profiling notebook

## Phase 4 — Streaming (near-real-time)

- [ ] Replay emitter: datagen output re-emitted as an accelerated event stream (file-source landing dir first)
- [ ] Streaming Bronze → Silver with Structured Streaming (`foreachBatch` quarantine routing, checkpointed, exactly-once)
- [ ] Streaming velocity rule (windows + watermarks) evaluated against ground truth; heavy typologies stay nightly-batch — the realistic hybrid
- [ ] Concepts notes: event-time vs processing-time, watermarks & late data, exactly-once semantics
- [ ] Stretch: swap file source for Redpanda (Kafka-compatible broker); streaming layering rule as a stream-stream join

## Phase 5 — Simulation UI (north star)

An educational UI where a user composes a scenario — batch or stream,
CSV or parquet, which typologies and corruptions — presses play, and
*watches* the pipeline run: batches landing, rows splitting into Silver
vs quarantine, detections lighting up, then the ground-truth reveal
(caught vs missed vs false positive), with links to the code behind each
stage. The backend runs the real pipeline; the registries make every
option discoverable automatically; determinism makes scenarios shareable
and replayable by seed.

- [ ] Run API (FastAPI): start run from a composed config, `run_id` isolation, status
- [ ] Event stream over WebSockets, fed by the per-run event log (groundwork lands from Phase 1b — see pipeline design principles)
- [ ] Frontend: pipeline visualization, playback speed, batch vs streaming animations
- [ ] Ground-truth reveal view: detections vs answer key, per-rule precision/recall
- [ ] "Show the code" links from each visual stage to the source that ran
- [ ] `make ui` Docker Compose target

## Backlog (unscheduled)

- [ ] "Bad file day" writer-level corruption (truncated/garbled batch files)
- [ ] Stable per-account salary amounts
- [ ] Cross-account structuring scenario (spread over one customer's accounts) + matching detection
- [ ] `datagen.dev.yaml` / `datagen.full.yaml` / `datagen.stress.yaml` profiles
- [ ] Evaluate upgrade to Spark 4.x + Delta 4.x (raises minimum Java to 17, adds Java 21 support)
- [ ] Schema contract evolution policy (allowed changes, versioning, deprecation windows)
- [ ] Batch files should be keyed by processing date, not event_ts — a future_timestamp-corrupted row must stay in its original day's batch (today it teleports into its own far-future batch file)
