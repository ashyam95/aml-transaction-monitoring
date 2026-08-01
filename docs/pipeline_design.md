# Core Pipeline — Design (Phase 1)

Turn `data/raw/` batches into Bronze → Silver → Gold Delta tables with plain
PySpark, and prove correctness against the generator's ground truth: every
corrupted row quarantined with the right reason, every injected scenario
measured for detection.

> Written as the Phase 1 design. Orchestration (Airflow, Docker) landed in
> Phase 2 and is documented in [`concepts/orchestration.md`](concepts/orchestration.md);
> the design decisions below still describe how the pipeline works, and the
> DAG is thin wiring over these same functions.

---

## Sub-milestones (one PR each)

| # | Scope |
|---|---|
| **1a** | Spark + Delta foundation, Bronze ingest with audit columns, schema contract enforcement, idempotent re-ingest |
| **1b** | Quality gates + quarantine (`failure_reason` per check, one check per corruption type), Silver transforms (casting, dedup, PII masking), PII registry |
| **1c** | Gold detection rules — R1 structuring & R3 velocity (windowed aggregations), then R2 layering (account-graph self-join) & R4 draining (lag/lead) — and the SAR candidates table |
| **1d** | Cross-layer reconciliation report + evaluation harness (per-rule precision/recall vs `ground_truth/labels.csv`, quarantine vs `corruptions.csv`) |

## Acceptance criteria (executable, run in CI on a small generated dataset)

1. **Zero loss** — every Bronze row lands in exactly one of Silver or quarantine.
2. **Perfect quarantine** — 100% of ground-truth-corrupted rows quarantined
   with the matching reason; zero clean rows quarantined.
3. **Detection floor** — per-rule recall on injected scenarios above an
   asserted threshold; false-positive rate measured and *documented*, not
   asserted (FPs are realistic and feed the threshold rationale in
   `docs/aml_rules.md`).

---

## Layer contracts

### Bronze — raw, structurally validated, auditable

- Input: one daily batch CSV (`batches/batch_YYYY-MM-DD.csv`).
- **Structure enforcement**: the batch's columns must exactly match
  `config/schemas/bronze_transactions.json` (names and order). Extra,
  missing, or reordered columns fail the whole batch loudly — no partial
  ingest. The JSON file is the neutral contract between generator and
  pipeline: neither imports the other's code, and each side has a test
  asserting conformance.
- **Raw fidelity**: all business columns stored as *strings*, exactly as
  received. Bronze never casts — a value that fails typing is evidence, and
  evidence belongs in the audit trail, not silently nulled at the door.
  Typed casting happens in Silver, where failures route to quarantine.
- Audit columns added: `batch_id` (from the filename date), `source_file`,
  `ingested_at`.
- Storage: Delta table partitioned by `batch_id`. **Idempotency rule**:
  re-ingesting a batch replaces its own partition (`replaceWhere`), so
  re-runs are safe and never duplicate.

### Silver — typed, validated, deduplicated, masked (1b)

- Casting per the contract's declared types; cast failure → quarantine
  (`failure_reason = "cast:<column>"`).
- One named check per corruption type the generator injects:

  | Check | Catches corruption |
  |---|---|
  | not-null on required fields | `null_fields` |
  | `amount > 0` | `nonpositive_amount` |
  | `event_ts` sanity window | `future_timestamp` |
  | account exists in dimension | `unknown_account` |
  | balance tie-out | `balance_break` |
  | first-seen wins on `txn_id` | `duplicate_txn` |

- **Duplicate semantics** (decided now, so tests are unambiguous): keep the
  first row per `txn_id` in ingest order; quarantine subsequent copies as
  `duplicate` — even when the copies differ (a replay can carry later
  corruption).
- **Duplicate scope**, which is the part that has to be said out loud:
  `process_batch` handles one `batch_id`, so "first row in ingest order" means
  nothing on its own — a replay in the next day's file would be a first row
  too. The check also compares against `txn_id`s ingested in the previous
  `DEDUP_LOOKBACK_DAYS` days, read from **Bronze** so that reprocessing a batch
  does not see its own earlier output. The window is bounded, so a replay older
  than the lookback is missed by design. Leaving this scope unstated is exactly
  how it went wrong once already.
- PII masking: salted SHA-256 on names and account numbers. The salt comes
  from an environment variable and a *cryptographic* RNG — never from the
  simulation seed, never committed.

### Gold — detections (1c)

- One output table of SAR candidates: `rule_id`, `account_id`, evidence
  window, triggering aggregates, `detected_at`.
- Rule thresholds live in config and deliberately mirror the datagen
  scenario knobs. `reporting_threshold` is shared: it moves to
  `config/common.yaml`, loaded by both datagen and the pipeline, with a
  test asserting agreement.

### Reconciliation & evaluation (1d)

- Per-batch report: Bronze rows = Silver + quarantine; amount sums
  reconcile across layers.
- Evaluation joins detections ↔ `ground_truth/labels.csv` and quarantine ↔
  `ground_truth/corruptions.csv` — the only place ground truth is ever read.

---

## Engineering decisions

- **Local Spark, pip-installed** (`pyspark 3.5.x` + `delta-spark 3.3.x`,
  Java 17+); the same session factory runs inside the Airflow image. A virtualenv
  (`.venv`) avoids the Debian system-setuptools bug that breaks pyspark's
  sdist build.
- **One shared SparkSession per test run** (session-scoped pytest fixture,
  `local[2]`). Session startup is ~10s; per-test sessions would drown CI.
- **Tests generate their own input** using the datagen package with a tiny
  seeded config — the generator is the pipeline's fixture factory, and
  ground truth makes assertions exact instead of hand-crafted.
- **CI** gains a `setup-java` step; the pipeline test suite runs on a small
  generated dataset to keep wall-clock in budget.
- **Every stage narrates itself.** Each pipeline stage returns a structured
  stats dict (as `ingest_batch` already does) and, from 1b onward, appends a
  structured event to a per-run log. This is deliberate groundwork for the
  Phase 5 simulation UI, which will animate the pipeline from exactly these
  events — cheap to accrete stage-by-stage, miserable to retrofit.
- **Every stage signs its work.** From 2c, each stage also stamps its
  `run_id`, name, and inputs into the Delta commit it makes, so the narration
  in the event log and the versions on disk share one identity and can be
  joined after the fact (`ops.lineage`).
