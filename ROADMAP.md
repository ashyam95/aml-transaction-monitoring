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

**1a. Spark foundation + Bronze** ✅
- [x] Spark + Delta test harness (shared session fixture; datagen as fixture factory)
- [x] Bronze ingest: audit columns (`batch_id`, `source_file`, `ingested_at`), raw-string fidelity
- [x] Schema contract (`config/schemas/bronze_transactions.json`) enforced on both sides
- [x] Idempotent re-ingest (partition replace per batch)

**1b. Quality gates + quarantine + Silver** ✅
- [x] One named check per corruption type; failing rows → quarantine with `failure_reason`
- [x] Silver: type casting (failures quarantined), first-seen dedup on `txn_id`
- [x] PII masking (salted SHA-256, crypto-grade salt via env var) + registry-driven masking (`config/pii_registry.yaml`)
- [x] Per-run event log (`RunLog`): bronze and silver stages narrate stats as JSONL

**1c. Gold detection rules** ✅
- [x] R1 structuring + R3 velocity (windowed range-frame aggregations)
- [x] R2 layering (time-bounded self-join) + R4 draining (forward dormancy frame)
- [x] SAR candidates table; thresholds in `config/detection.yaml`; `reporting_threshold` agreement test vs datagen
- [x] Scenario target disjointness in datagen (two scenarios on one account contaminate each other's pattern)

**1d. Reconciliation + evaluation** ✅ — Phase 1 complete
- [x] Per-batch reconciliation report (row counts + amount sums tie out; Delta table + events)
- [x] Evaluation harness: per-rule recall + two-way precision vs labels; corruption→quarantine tie-out with per-type reason-match rates; JSON report
- [x] Acceptance criteria green in CI: zero loss, perfect quarantine, detection floor (recall 1.0 on the seeded fixture)

## Phase 2 — Orchestration & governance
**2a. Airflow DAG + container stack** ✅
- [x] Airflow 3.3 DAG (TaskFlow/Task SDK): ingest → silver → {detect, reconcile}; logical date = batch_id; catchup backfill over the simulated month; Docker Compose stack (LocalExecutor, slim)

**2b. Governance & rule documentation** ✅
- [x] `docs/governance.md`: classification, PII inventory, masking/salt policy, quarantine policy, access tiers (with the honest "no real IAM here" framing + managed-platform mapping), retention vs time-travel tension, audit-trail inventory
- [x] `docs/aml_rules.md`: per-rule typology, logic with code pointers, threshold rationale, measured recall/two-way precision, evasion and false-positive discussion
- [x] `docs/data_dictionary.md` **generated** from the schema contract + PII registry + detection config (`make docs`), with a CI drift guard
- [x] `QUARANTINE_REASONS` / `SAR_COLUMNS` promoted to load-bearing constants so docs and behavior share one source
- [x] Concepts note: data governance (policy vs mechanism, minimisation over permission, generated catalogs)

**2c. Provenance & time travel** ✅
- [x] One `run_id` per run, shared by the event log and every Delta commit (Airflow passes its own run id through)
- [x] Commit-level provenance: every write stamps run/stage/batch/source into the Delta log via `userMetadata`
- [x] `ops.lineage` derived from `DESCRIBE HISTORY` across every pipeline table; `LINEAGE_COLUMNS`/`STAGES` load-bearing and documented by the generated dictionary
- [x] Delta time travel demo (`make timetravel`): point-in-time reconstruction of the SAR candidate list, with the `VACUUM` horizon caveat
- [x] Concepts note: lineage granularities, how lineage is captured in practice (query logs, OpenLineage, framework metadata, commit metadata), time travel vs backups vs SCD2

Scope note: this is **run/version provenance**, not column-level lineage.
Capturing that over DataFrame code means walking Spark's logical plan — see
the backlog item for running the OpenLineage Spark integration, and Phase 3
where dbt makes column lineage tractable over SQL.

## Phase 3 — Serving & performance

**3a. dbt marts over DuckDB** ✅
- [x] dbt project (`dbt-duckdb`) reading Delta **in place** via `delta_scan()` — no parquet export, marts always reflect the current table version
- [x] 4 staging views + 4 marts: `alerts_daily`, `sar_candidates_enriched`, `account_risk`, `data_quality_daily`
- [x] 35 dbt data tests including two custom generic tests (`positive`, `unique_combination`) written in-project instead of pulling in dbt_utils
- [x] **Enforced contracts on all four marts** (`contract: enforced` + `data_type` per column) — a rename or type change fails the build, not a dashboard; staging deliberately uncontracted since its only consumers are the marts
- [x] Every model and column documented, so `dbt docs` renders a real catalog rather than a bare graph
- [x] Singular test re-asserting the 2e window invariant in SQL, so it is guarded on both sides of the stack
- [x] `silver.accounts` published by Spark with identifiers masked per the PII registry — the analyst-facing copy the registry always required
- [x] dbt runs inside `make test` against a fixture lake, so CI covers it
- [x] Concepts: `where-dbt-fits.md` extended with what was built; `lineage-and-time-travel.md` gains the column-lineage section now that models are SQL

**3b. Standalone Spark cluster** ✅
- [x] spark-master + spark-worker in Compose, both launched from the Spark distribution inside pyspark (`spark-class`) so the cluster cannot drift from the driver's Spark version — and no second image
- [x] `SPARK_MASTER` flips `build_spark` from `local[2]` to cluster mode; the CLI, DAG and tests are identical between the two
- [x] `cluster_config()` sets driver networking only in cluster mode; `spark.driver.host` deliberately unpinned so `docker compose run` one-offs work
- [x] Topology tests over docker-compose.yaml: identical data mount path, one shared image, bounded worker resources
- [x] Verified for real: worker registered (2 cores / 2 GiB), a full DAG day ran as five separate applications on the cluster (bronze, silver, reconcile, detect, lineage), reading and writing Delta through the shared mount
- [x] Concepts note: driver/executor topology, the three failure modes, and what standalone lacks vs YARN/K8s

**3c-prep. Scale the generator** ✅
- [x] Counterparty selection is O(1) per draw instead of an O(n²) dict of lists — the wall that made a large world impossible (400M references at 20k accounts)
- [x] Byte-identical output, proven by a new checked-in dataset fingerprint rather than asserted
- [x] `config/datagen.stress.yaml`: 10,000 accounts over 90 days — 1,821,174 rows at the time, 2,879,772 once salary stopped being dropped as an overdraft (see 3c-prep(b)); the config header carries the current measurements
- [x] `make datagen CONFIG=...` selects the world size
- [x] **Pipeline verified end to end on 1.82M rows**, not just generation: zero-loss holds, 90/90 batches reconcile, quarantine stays 1.0/1.0, 805s with stock settings and 0.1 GB driver RSS
- [x] **Ground-truth integrity fixed.** The drain used to predict its amount at injection time, leaving 1-4% of margin against background outbound that averaged 16,433 versus 4,766 of margin; the Ledger dropped it as an overdraft while the label survived, so the answer key claimed transactions absent from the data and evaluation scored them as misses (R4 read recall 0.53 at scale for this reason, not because detection regressed). The drain now carries only the share it takes and the Ledger resolves it against the real balance
- [x] `verify_labels()` fails the generator loudly when a label outlives its transactions — the invariant was already asserted in a test that only ran on the dev profile, where it never tripped

**3c-prep(b). Salary comes from outside the bank** ✅
- [x] Payday is a `CASH_IN` with a null `orig_account` instead of a `TRANSFER` out of a randomly chosen customer — no account inside the modelled bank is debited to pay someone's wages
- [x] Each worker's salary is drawn once from a `salary:{account_id}` stream, so it is the same every payday and still changes with the master seed
- [x] `PersonaStrategy` takes the `RngFactory` by constructor injection, which is what makes a per-account (rather than per-account-per-day) trait expressible at all
- [x] **The world can now fund itself.** The old shape had the "employer" paying a wage they usually could not afford, so the Ledger dropped the salary, so the worker went broke, so their spending was dropped too: 26% of all background transactions vanished and 261 of 500 accounts ended the month under $50. Now 9.4% and 113
- [x] **Both open scale defects closed by this one change.** On 2.88M rows: R4 draining recall 0.63 → **1.00** (60/60 injected drains caught, zero misses of any kind), and R3 velocity precision 0.14 → **0.65** — the erratic balances were poisoning the velocity baselines as well. R1 and R2 stay 1.00/1.00, quarantine stays 1.00/1.00 on 22,763 corrupted rows
- [x] Fingerprints deliberately re-pinned (dev 1,121 rows, full 50,550) and every measured number in the docs re-measured against the new data

**3c. Performance, measured** ✅
- [x] **Measured from Spark's event log, not the UI** — `bench/metrics.py` reads stage totals and per-task timings back out of the JSON-lines log, so every number in the doc has a `make bench` behind it instead of a screenshot that dies with the application
- [x] Delta's snapshot-reconstruction stages are excluded by name: counting them put a constant ~96 KB of shuffle on every arm of every experiment, including a pure map that shuffles nothing, and their one-task stages made the skew ratios meaningless
- [x] `docs/performance.md` + concepts note: broadcast vs sort-merge, three skew experiments, partition pruning, native-vs-UDF masking
- [x] **Broadcast hint is worth 545 MB of shuffle and 1.09 GB of spill** on Silver's account join. Forcing the comparison needs *both* auto-broadcast thresholds off — AQE re-broadcasts at runtime, and a benchmark that missed that would report two identical arms
- [x] **Salting pays in exactly one of three plausible places, and the two misses are the lesson.** A `groupBy` on a 78.65% key shuffles 4.9 KB because Spark combines map-side, so salting made it 10x heavier; R2's account join has no hot key at all (biggest is 0.05%) and a pre-join filter cuts 2.86M rows to 1,392; but the same hot key in a *join* put 3727x the median task's work on one task and spilled 911 MB, which salting took to zero
- [x] Correctness before timing: the salted join and salted aggregation are both proven to return the plain result, and the UDF arm is proven to compute the same hash as `sha2`
- [x] **The one measurement that changed the code.** `spark.sql.shuffle.partitions` was pinned at 4; at 2.9M rows that is the only setting that spills, and it spills 1.09 GB. AQE does not rescue it — it coalesces partitions down and can split skewed ones, but never splits one that is merely too big, so a low value is a floor it cannot lift. `session.py` now derives it from where it runs (4 local, 200 cluster, `SPARK_SHUFFLE_PARTITIONS` overriding), leaving the suite untouched
- [x] **Verified on the standalone cluster**, driver in a container so the lake sits at the executors' path. Every plan-level number is byte-identical to the local run — 545.4/538.3/512.7/472.1 MB shuffled at 4/16/64/200 partitions, same spill — which is the argument for reporting bytes rather than seconds, falling out of the measurement instead of being asserted. Wall times roughly doubled and re-ranked the partition counts again
- [x] No claim survived about an *optimal* partition count: the wall-time minimum moved between 16 and 64 across identical runs, so the honest finding is the spill floor, not a winner

**3e. Parquet batch source** ✅
- [x] `output.batch_format: csv|parquet` on the generator; Bronze **discovers** the format from the files it finds rather than being told, so there is no second setting to disagree with the producer. One batch in two formats is refused instead of ingested twice
- [x] The structural gate reads the schema from wherever the format keeps it — a line of text for CSV, the footer for parquet — and is otherwise unchanged. Equivalence is pinned by a test: same rows, either container, identical Bronze
- [x] **Found and fixed: the text of a timestamp was never stable.** `to_csv` formats in chunks and decides per chunk whether to print fractional seconds, so one stress batch held 28,568 timestamps as `07:00:00` and 13,325 as `07:00:00.000000` — from one column. Arrow (the parquet path) pads unconditionally, and is used only because pyarrow happens to be installed. Both writers now start from one explicit representation; the CSV set shrank 404 MB → 389 MB, all of it padding that meant nothing
- [x] The test that missed it compared column names and row counts, not values. It now compares cell by cell — 0 differing cells out of 1.8M at stress scale
- [x] **Parquet is 48% smaller and no faster to ingest** (389 MB → 202 MB; 4.4s vs 4.2s reading all 14 columns). Reading 2 of 14 it is 2.6x faster than CSV, because skipping is where parquet's speed comes from and Bronze by design skips nothing. So: choose it for storage and for schema-in-the-footer safety, not for load time
- [x] Concepts: the enforcement contrast, and why the parquet batches carry strings — a typed source cannot hold the malformed values `cast:amount` exists to catch, which moves the failure to the producer rather than removing it
- [ ] Data profiling notebook
- [ ] Analyst query notebook over the dbt marts

**3d. dbt in the DAG** ✅
- [x] `build_marts` task runs `dbt build` after detection, reconciliation and the account dimension — models *and* their tests, so a contract violation fails the task instead of reaching a dashboard
- [x] **The two paths had already diverged.** dbt declares `silver.accounts` as a source and the CLI writes it; the DAG never did. On a fresh lake the mart build would fail on a missing table, and on a lake someone had once built by hand it would silently serve whatever that run left behind. `publish_accounts` was the missing task
- [x] Regression guard: a test parses `sources.yml` and asserts every source is in the DAG's `WRITTEN_TABLES`, so a source without a producer fails in CI rather than in a mart. Verified by reintroducing the bug and watching it fail
- [x] **dbt cannot be installed beside Airflow 3.3** — its constraints pin `isodate==0.7.2`/`pathspec==1.1.1`, dbt-common needs `isodate<0.7`/`pathspec<1.1`, and the image fails to build with ResolutionImpossible. dbt gets its own virtualenv and the task shells out to it. This is the reason `ExternalPythonOperator` and Cosmos exist, met first-hand rather than read about
- [x] `./dbt` mounted into the containers; concepts note extended with who runs dbt and why isolation is forced rather than chosen

## Phase 4 — Streaming (near-real-time)

**4a. Streaming foundation** ✅
- [x] Replay emitter: batch files re-emitted into a landing directory in batch order, paced, and **atomically** — a file source will happily read a half-written file, so each lands under a dotted name and is renamed
- [x] Streaming Bronze: file source with the contract's schema (never inferred), `foreachBatch`, checkpointed, `maxFilesPerTrigger` bounded so a fresh query against a full directory is not just a batch job
- [x] **Exactly-once is two mechanisms.** The checkpoint stops re-*reads*; Delta's `txnAppId`/`txnVersion` stop re-*writes*, which is what a driver dying between committing data and recording progress would otherwise cause. Both pinned by tests, including that idempotency does not degenerate into ignoring everything after the first write
- [x] Equivalence with the batch path asserted row-for-row — if the two disagree there is no point comparing anything else
- [x] `make stream` runs it: files land while a query consumes them, so the stream is watched noticing files that appear *after* it started
- [x] Concepts note: triggers, checkpoints, why exactly-once is a property of the sink, and the `foreachBatch` scope trap
- [x] **Silver deliberately not streamed yet.** Its dedup is a window over `txn_id`; inside `foreachBatch` that silently narrows to "within this micro-batch". Resolved in 4b-dedup below, which found the batch path had the same defect
**4b-prep. Late arrival** ✅
- [x] `late_arrival: {rate, max_delay_days}` moves **only** the delivery date — which daily batch a row lands in. `event_ts` is never touched, so no rule can tell the difference; a test asserts the transaction facts stay byte-identical with it on
- [x] **The gap it closes:** the lag between event time and arrival was exactly 0 for all 50,156 rows, measured. Watermarks were untestable — one that never has to wait proves nothing
- [x] Heavy-tailed delays (each day half as likely as the last), because a uniform draw puts p99 at the maximum and makes choosing a watermark a non-question. Measured at rate 0.15 / max 4: p50=0d, p95=2d, **p99=3d**, and a 3-day watermark would drop 0.89% of rows — a decision with a number rather than a guess
- [x] Default `rate: 0.0`, so the existing dataset and every checked-in fingerprint are unchanged and this is opt-in
- [x] Rows delayed past the end of the run are **clamped, not dropped** — dropping would delete rows the ground-truth labels reference, the failure `verify_labels` exists to catch
- [x] Deliberately distinct from the `future_timestamp` corruption, which pushes the event *ahead* of its batch; late arrival leaves the event alone and delivers it *behind*. The first test helper conflated them and had to be corrected
**4b-dedup. Make dedup independent of delivery** ✅
- [x] **The design question dissolved instead of being answered.** The plan was to pick a streaming dedup strategy that matched the batch path. First check: could the data tell the candidates apart? It could not — `duplicate_txn` appends a copy sharing the `txn_id`, and delivery was keyed *by* `txn_id`, so both copies always landed in the same file. Every strategy scores identically on that input
- [x] `duplicate_replay_delay_days` makes delivery a property of the **row**, not of the transaction — two rows can share an id and still arrive on different days, which is what an upstream retry looks like. Default `0`, so every checked-in fingerprint holds
- [x] **Feeding that input to the batch pipeline found the same bug there.** `process_batch` filters Bronze to one `batch_id` *before* the dedup window runs, so it was never table-scoped either. 5 of 6 cross-file replays landed in Silver as two independent transactions. The reference implementation had the defect the streaming design was trying to avoid
- [x] **Zero loss held the entire time.** `bronze == silver + quarantine` is true whether a replay is rejected or accepted — the totals balance either way. A reconciliation check cannot see a row that went to the wrong side of a split
- [x] Fix: `previously_seen()` left-joins the `txn_id`s from the previous `DEDUP_LOOKBACK_DAYS` days. Read from **Bronze**, never from Silver — `process_batch` overwrites its own partition, so reading its own output would make a re-run quarantine rows the first run accepted
- [x] The window is bounded on the partition column as a **string**: `batch_id` is `YYYY-MM-DD`, lexical order is chronological, so the planner prunes to ≤ `lookback_days` partitions instead of scanning. An unbounded check costs more every day the feed runs while what it looks for stays the same size
- [x] The invariant that matters: build the same world twice, replays together and replays a day apart, and Silver and quarantine come out **identical**. Which extract a row travelled in no longer changes the answer
**4b. Streaming Silver** ✅
- [x] `stream_silver`: a Delta stream over Bronze driving Silver, equivalence with the batch path asserted **cell for cell** across Silver *and* quarantine — `failure_reason` included, because a narrowed dedup shows up there and nowhere else
- [x] **The stream carries notification, not data.** Silver has two things scoped to a batch — the first-seen dedup window and the `replaceWhere batch_id = ...` write — and a micro-batch is an arbitrary slice of rows. Transforming slices directly would narrow the dedup window again and make `replaceWhere` delete rows that had not arrived yet. So each micro-batch is reduced to the `batch_id`s it touched and each is processed whole
- [x] The general lesson, which is the point: `foreachBatch` lets batch code run unchanged, but the *unit your logic is correct over* does not change because the delivery mechanism did. Find the unit first, then decide what the stream may hand you
- [x] Cost stated rather than hidden: a batch arriving across several micro-batches is processed more than once. `replaceWhere` rebuilds the partition instead of appending, so repeats **converge** — pinned by `TestABatchArrivingInPiecesConverges` — but a badly trickling feed would want a completeness signal instead
- [x] `make stream` runs the full chain, two queries drained in dependency order (Bronze first: its sink is Silver's source)
**4c. Watermarked daily aggregates** ✅
- [x] `daily_activity` extracted from `rule_velocity` so batch and stream cannot drift — if the two computed "activity" differently, comparing their alerts would measure the divergence rather than the watermark
- [x] `stream_daily_activity`: 1-day tumbling window on `event_ts`, `withWatermark`, **append** output mode. Append publishes a window once, after the watermark closes it, so a count is only ever published when final; `update` is cheaper and earlier and produces alerts that get *retracted*, and a retracted SAR alert is worse than a late one
- [x] **Off-by-one #1**: Spark's watermark is `max event time seen - delay`, not "day boundary minus delay". Reading day D+k the newest event is at the *end* of D+k, so retaining rows k days late needs a delay of ~k+1. Measured: at 4 days, rows ≤3 days late are all kept and ≥4 all dropped. Sizing straight off the p99 of 3 would silently lose the rows you budgeted for
- [x] **Off-by-one #2, which broke the tests written to catch it**: a stream that stops does not flush. Append holds a window until the watermark passes its end, the watermark only moves on new data, so the last `watermark_days + 1` days stay open forever. On 8 days of input with no lateness at all, batch produced 8 days and the stream 3. Nothing lost — *pending*. A live feed resolves it tomorrow; a bounded run never does
- [x] That is the mechanism that **forces** the hybrid rather than a preference for it: the nightly pass is the half that has every row, including the ones the watermark let go and the ones still in state
- [x] The contract asserted is not equality — it is "closed days identical, open days unpublished, and every remaining disagreement attributable to a row later than the watermark allows". Plus `test_lateness_actually_costs_something`, because the first `late` fixture used a 3-day delay against a 4-day watermark and every explanation test passed with nothing to explain
- [ ] Streaming R3 scored against the same ground truth as batch R3, reading its baseline from the aggregate table; heavy typologies stay nightly-batch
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

**2d. Full-project audit fixes** ✅
- [x] Contract nullability is enforced, not decorative: `required_null` is derived from the schema contract (`nullable` + a new `required_unless`), closing a gap where `txn_type`/`channel`/`currency` were declared required and never checked
- [x] Reproducibility pins tightened — numpy and pandas pinned exactly, like Faker, since NumPy does not guarantee `Generator` stream stability across releases
- [x] Airflow image installs only `requirements-pipeline.txt` under Airflow's constraints, with `pip check` — no test runner or generator in a runtime image, and no fight with Airflow's own numpy/pandas pins
- [x] Compose no longer defaults `AML_MASKING_SALT`; the orchestrated path fails fast like the CLI
- [x] Evaluation fails loud on an answer-key scenario type no rule scores, mirroring the corruption-type behaviour
- [x] Dead code removed (`TXN_TYPES`/`CHANNELS`, the `accounts.py` shim), bugbear lint added, CI caches the Delta jars, stale Phase-1 doc claims corrected

Not fixed here, deliberately: SAR evidence windows (see 2e) — a behaviour
change that deserved its own review.

**2e. Alert windows describe the pattern that fired** ✅
- [x] Matches are grouped into episodes before becoming alerts, so `window_start`/`window_end` bound the transactions that triggered the rule instead of every match in the account's history
- [x] Per-rule episode gaps (24h structuring, 60min layering, 1 day velocity, 7 days draining); R2 windows now open at the arrival, not the departure
- [x] Invariant test: an alert can never span more than the window its rule looks at

The defect was **latent on the seeded dataset** — no account matches one rule
in two separated episodes, so alert counts were unchanged (R1 5, R2 14, R3 7,
R4 10 at the time) and every window already sat inside its rule's bound. It is
proven by tests that construct a repeat offender, which is what the generator
cannot currently produce.

## Backlog (unscheduled)

- [ ] Repeat-offender scenarios: the generator gives each scenario a disjoint account and runs 30 days, so no account ever triggers the same rule twice in separated episodes. Real AML data is full of repeat offenders, and their absence is why the 2e window defect stayed invisible in the fixture — a `repeat` knob (inject the same typology N times on one account, weeks apart) would exercise episode splitting, alert dedup, and case-management grouping for real
- [ ] "Bad file day" writer-level corruption (truncated/garbled batch files)
- [ ] Cross-account structuring scenario (spread over one customer's accounts) + matching detection
- [ ] `datagen.dev.yaml` / `datagen.full.yaml` / `datagen.stress.yaml` profiles
- [ ] Evaluate upgrade to Spark 4.x + Delta 4.x (raises minimum Java to 17, adds Java 21 support)
- [ ] Schema contract evolution policy (allowed changes, versioning, deprecation windows)
- [ ] R3 velocity precision is 0.65 at 10,000 accounts against 0.67 at 500 — close enough that the rule now looks scale-stable, but it has only been measured at two sizes. Worth a third point (and a look at whether the remaining false positives are the same busy-merchant population at both scales) before claiming the thresholds generalise
- [ ] Streaming generator writer: the simulator holds every Transaction in memory and materialises one DataFrame (~1.4 GB per million rows, measured at 2.88M), so ~5M rows is the ceiling on a 15 GB machine. Writing per-day and discarding needs the Ledger's global timestamp ordering and the corruption pass reworked — a real redesign, not a tweak
- [ ] Scale-harden evaluation: metrics via distributed joins instead of driver-side collect of quarantined rows (dev-only today, breaks at production volume)
- [ ] Column-level lineage: run the OpenLineage Spark listener (plan-derived) + Marquez in Compose, and compare captured vs declared vs parsed lineage in the concepts note
