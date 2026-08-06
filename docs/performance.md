# Performance, measured

Every number here comes from `make bench`, which runs each variant as its own
Spark application and reads the cost back out of Spark's event log. Nothing was
read off the Web UI: the UI dies with the application, and a screenshot is not
something a reader can re-run. The raw output is checked in as
[`perf_results.json`](perf_results.json).

The concepts behind all of this — what a shuffle *is*, why a broadcast join
avoids one — are in
[concepts/why-distributed-work-costs-what-it-costs.md](concepts/why-distributed-work-costs-what-it-costs.md).
This page is what happened when we measured.

## What was measured, on what

| | |
|---|---|
| Dataset | `config/datagen.stress.yaml` — 2,879,772 rows, 10,000 accounts, 90 days |
| Silver rows | 2,856,991 |
| Runner | `local[2]` on a 4-core container; §7 repeats two experiments on the standalone cluster |
| Measured action | a `noop` write, which computes every row and column without timing a disk sink |

**Read the byte counts, not the clock.** Bytes shuffled, bytes spilled, and the
task-time distribution are properties of the query plan and reproduce run to
run. Wall times on two executor threads do not: across two runs of the same
sweep the fastest partition count moved from 16 to 64, and one arm changed by 3x
because a background process started mid-run. Every wall time below is there to
show a direction, never a throughput figure.

Each variant pays a cold JVM. Fair between arms, noisy in absolute terms.

---

## 1. Broadcast vs sort-merge join

**The join:** `silver._failure_reasons` joins 2.86M transactions to the 10k-row
account dimension to check referential integrity. The pipeline hints it with
`F.broadcast()`.

| | broadcast | sort-merge |
|---|---:|---:|
| Data shuffled | **0 B** | 545.4 MB |
| Spilled to disk | **0 B** | 1.09 GB |
| Stage time | 3.5s | 17.8s |

The spill is the story. 545 MB did not fit in memory, so Spark wrote 1.09 GB to
disk and read it back — twice the shuffle volume, because it spills on both the
write and the read side. This is the cliff people fall off when a dimension
quietly grows past the broadcast threshold: not a gentle slowdown, a step change
into disk.

**Forcing the comparison took two knobs, not one.** Setting
`spark.sql.autoBroadcastJoinThreshold: -1` alone is not enough — Adaptive Query
Execution re-broadcasts at runtime once it sees the real size, so the "shuffle"
arm silently becomes a second broadcast arm.
`spark.sql.adaptive.autoBroadcastJoinThreshold` has to be off too. A benchmark
that missed this would report two identical arms and conclude the hint does
nothing.

**Caveat worth stating:** broadcasting collects the small side to the driver
before shipping it. This result is an argument for hinting joins you *know* are
small, not for raising the threshold.

---

## 2. `spark.sql.shuffle.partitions` — the one measurement that changed the code

The pipeline pinned this at **4**, a value chosen so the test suite is not 200
tasks of scheduling overhead per shuffle. The same sort-merge join, split
different ways:

| partitions | shuffled | spilled | stage time |
|---|---:|---:|---:|
| **4** | 545.4 MB | **1.09 GB** | 11.9s |
| 16 | 538.3 MB | **0 B** | 9.6s |
| 64 | 512.7 MB | **0 B** | 14.1s |
| 200 | 472.1 MB | **0 B** | 16.2s |
| 4, AQE on | 545.4 MB | **1.09 GB** | 15.7s |

**4 is the only setting that spills, and it spills 1.09 GB.** Going to 16 costs
nothing and removes all of it. That result held identically across two runs.

**Adaptive Query Execution does not rescue it.** This is the part worth
internalising: AQE *coalesces* partitions that turn out too small and can split
skewed ones, but it never splits a partition that is simply too big. A low
setting is a floor AQE cannot lift — the last row spills exactly as much as the
first.

So the asymmetry is: **setting it too high costs you scheduling overhead that
AQE will largely clean up; setting it too low costs you disk, and nothing will
clean that up.** Which is why Spark's own default is 200 rather than 4.

**What did *not* survive the measurement** is any claim about an optimum. The
wall-time minimum moved between 16 and 64 across two runs of the identical
sweep — two executor threads is far too noisy to rank them, and quoting "64 is
best" from one run would have been the kind of number this document exists to
avoid.

**The change:** `session.py` now derives the value from where it is running
(`shuffle_partitions()`) — 4 locally, 200 on a cluster, `SPARK_SHUFFLE_PARTITIONS`
overriding both. The local value is unchanged, so the test suite is unaffected;
the cluster no longer inherits a laptop setting.

---

## 3. Skew, and when salting is worth it

Three experiments, because the first two both said "don't bother" and the reason
differed each time. Skew means one key holds a large **share of the data**; in
this dataset that is `txn_type`, where `PAYMENT` is **78.65%** of Silver.

### 3a. `groupBy` on the hot key — salting makes it worse

| | shuffled | spill | worst skew | time |
|---|---:|---:|---:|---:|
| plain, AQE off | 4.9 KB | 0 B | 8.0x | 0.6s |
| salted two-stage, AQE off | 49.2 KB | 0 B | 10.0x | 1.0s |
| plain, AQE on | 4.9 KB | 0 B | **2.2x** | 0.6s |

2.86M rows produce **4.9 KB** of shuffle. That number is the whole explanation:
Spark aggregates map-side first, so each partition sends one pre-aggregated row
per key and the hot key never travels. There is no hot-key shuffle to fix, and
salting just adds a second shuffle stage — 10x the bytes for a slower result.

**An associative `groupBy` is immune to key skew by construction.** Salting one
is a solution to a problem the engine already solved.

### 3b. R2's account self-join — no hot key to begin with

| | shuffled | worst skew | time |
|---|---:|---:|---:|
| plain | 300.5 KB | 12.5x | 4.1s |
| salted | 508.9 KB | 8.0x | 3.8s |

We expected merchant skew here and there is none, for two compounding reasons.

Account keys are not hot: 10,000 accounts over 2.9M rows leaves the biggest at
roughly 0.05%. Merchants have ~10x a casual user's row count, but 10x of
almost-nothing is still almost-nothing — **relative** imbalance is not
**absolute** dominance, and only the latter breaks a shuffle.

And R2 filters `amount >= 10000` before joining, which cuts 2,856,991 rows to
**1,392**. The most effective optimisation in that rule is a `where` clause
placed before the join, which is worth more than any join strategy.

### 3c. The hot key in a *join* — salting wins decisively

Same 78.65% key, but joined to a category dimension instead of aggregated, with
broadcast disabled so it must sort-merge. Now there is nothing to combine
map-side, and every one of PAYMENT's 2.2M rows has to travel.

| | shuffled | spill | worst skew | time |
|---|---:|---:|---:|---:|
| plain sort-merge | 536.8 MB | 911.4 MB | **7642.0x** | 15.0s |
| salted (16 buckets) | 552.5 MB | **0 B** | **7.7x** | 9.6s |
| plain, AQE on | 536.8 MB | 0 B | 7.5x | 12.7s |

**One task did 7,642 times the median task's work** and spilled 911 MB doing it.
(The ratio is noisy — the other run measured 3,727x — but it is four digits
either way.) Salting spread that key over 16 buckets: the spill vanished
entirely and the job got ~36% faster, for 15.7 MB of extra shuffle from
replicating the dimension.

AQE alone also removed the spill, at a smaller time saving, without anyone
writing code.

### What the three together say

Salting is a **narrow** tool, not a default. It pays when a genuinely dominant
key travels through a shuffle that cannot combine map-side — which in practice
means joins, not aggregations. Two of our three plausible-looking candidates
turned out not to need it, and a benchmark is the only thing that told us which.

The order to try things: filter earlier → check the key distribution → leave AQE
on → hand-salt only what is left.

---

## 4. CSV vs parquet batch files

The generator can emit either (`output.batch_format`). Same 2,879,772 rows,
same string values — verified cell by cell across sampled batches, 0 differing
cells out of 1.8M compared — so this measures the container and nothing else.

| | on disk | read all 14 columns | read 2 of 14 |
|---|---:|---:|---:|
| CSV | 389 MB | 4.4s | 2.9s |
| parquet | **202 MB** | 4.2s | **1.1s** |

**Reading everything, parquet is a wash.** That surprises people, and it
shouldn't: parquet's speed comes from *skipping* — reading only the column
chunks you asked for, and only the row groups a predicate can't rule out.
Ask for all 14 columns of an all-string dataset and neither applies, leaving
decompression against CSV's text parsing. Roughly a tie.

**Ask for two columns and it is 2.6x faster than CSV** — and 4x faster than
reading all of itself. CSV barely improves (4.4s → 2.9s), because there is no
way to *not* read a CSV field: every line must be parsed in full to find the
commas, and projection happens after that work.

**What that means for this pipeline, specifically:** Bronze reads every column
by design — it stores the whole row as evidence. So parquet buys us **48% of
the disk and nothing on ingest speed**. The read win would land downstream,
where Silver, the rules, and the marts all read subsets — except they read
Delta by then, which is parquet underneath and already gets it.

Which is the honest summary: for a Bronze ingest, choose parquet for storage
and for the schema-in-the-footer safety (see
[concepts/schema-enforcement.md](concepts/schema-enforcement.md)), not because
it will make the load faster.

---

## 5. Partition pruning

Silver is written `partitionBy("batch_id")`, one directory per day.

| | rows read | shuffled | time |
|---|---:|---:|---:|
| full scan (90 batches) | 2,856,991 | 3.4 KB | 0.5s |
| one batch | **32,363** | 498 B | **0.1s** |

88x fewer rows, and the filter is applied while *listing files* — the other 89
directories are never opened. Partitioning is directory layout, not an index,
and the skill is choosing a column people actually filter on with enough rows
per value to be worth a file.

### 5a. What that pruning is worth: the dedup lookback

Silver's duplicate check compares a row against `txn_id`s from the previous
`DEDUP_LOOKBACK_DAYS` days. That is a join per batch against history, which
sounds expensive — the kind of thing you would expect to have to argue for.

Measured over all 90 stress batches, with replays delivered a day after the
rows they copy (`duplicate_replay_delay_days: 1`):

| | Silver rows | caught as `duplicate_txn` | Silver total (2 passes) |
|---|---:|---:|---:|
| lookback off | 2,859,835 | 23 | 565.1s, 556.8s |
| lookback 7d | **2,856,991** | **2,884** | 599.0s, 606.5s |

Two readings, and the first matters more than the timing.

**2,856,991 is the row count this project has been quoting for the stress
dataset all along** — from the world where every replay shared a file with its
original. Delivering those replays a day apart and switching the lookback on
reproduces it *exactly*, at 2.88M rows. Which extract a row travelled in now
changes Silver's contents by zero. With the lookback off, 2,844 transactions
are in Silver twice, and every balance and velocity rule counts them twice.

The gap between 2,844 extra rows and 2,861 extra catches is not an error: some
replays carry other corruption too, so they were already quarantined for a
different reason and now simply gain `duplicate_txn` alongside it.

The row counts are identical across both passes — this is deterministic, not a
sample. The wall times are not, which is why there are two of each: within an
arm the spread is ~8s, and **the two arms do not overlap** — both "off" runs
land below both "on" runs, with a floor of 34s between them. That is what makes
the cost real rather than noise. Its size is **6–9%**, and quoting a single
figure would be pretending to a precision two cold-JVM pairs do not have.

Single-digit percent is the finding worth having, because the obvious worry
about a join against history is that it would *not* be single-digit. It stays
cheap for the reason section 5 just measured: both bounds compare `batch_id` as
a string, `YYYY-MM-DD` sorts chronologically, so the lookback reads **7
partitions, not 90**. Written as an unbounded `WHERE batch_id < current` it
would still be correct and would scan the whole table every batch, growing more
expensive every day the feed runs while the thing it looks for stays the same
size.

This is the general shape rather than a one-off: bounding the past you consult
is the same instinct as a watermark. The difference is only that a watermark
bounds *state* and this bounds a *scan*.

---

## 6. Native expression vs Python UDF

Both arms compute the identical salted SHA-256 that `silver._mask` produces —
proven by a test, because timing two arms that compute different things measures
nothing.

| | shuffled | time over 2.86M rows |
|---|---:|---:|
| native `sha2` | 0 B | 1.0s |
| Python UDF | 0 B | 4.1s |

**4x, with no shuffle on either side.** The entire difference is serializing
every row out of the JVM to a Python worker and back. The preference order is
native expression → pandas UDF (Arrow batches) → plain Python UDF.

---

## 7. On the standalone cluster

Re-run against the Compose cluster (one worker, 2 cores, 2 GiB) via
`SPARK_MASTER=spark://spark-master:7077`, with the driver inside a container so
the lake sits at the same absolute path the executors see — the constraint from
[concepts/spark-local-vs-cluster.md](concepts/spark-local-vs-cluster.md).

**The plan-level numbers are identical. Every single one.**

| partitions | shuffled (local) | shuffled (cluster) | spilled (local) | spilled (cluster) |
|---|---:|---:|---:|---:|
| 4 | 545.4 MB | **545.4 MB** | 1.09 GB | **1.09 GB** |
| 16 | 538.3 MB | **538.3 MB** | 0 B | **0 B** |
| 64 | 512.7 MB | **512.7 MB** | 0 B | **0 B** |
| 200 | 472.1 MB | **472.1 MB** | 0 B | **0 B** |
| 4, AQE on | 545.4 MB | 545.4 MB | 1.09 GB | 1.05 GB |

Not "similar" — the same byte counts, because how much data a plan moves is a
property of the plan, not of the machine. This is the entire argument for
reporting bytes rather than seconds, and it is nice to have it fall out of the
measurement rather than be asserted.

Wall times roughly doubled (22–26s against 9.6–16.2s), which is what a real
network and a single 2-core executor cost against two in-process threads. They
rank the partition counts differently again, reinforcing that the wall-clock
ordering was never a finding.

**The `shuffle_partitions` change validated itself here.** The
broadcast-vs-shuffle sort-merge arm on the cluster shuffled 472.1 MB and spilled
**nothing** — because on a cluster it now gets 200 partitions instead of the
laptop's 4. Same experiment, same code, no spill, purely because the setting
follows the environment.

And AQE still spilled ~1 GB at 4 partitions on the cluster too, exactly as it
did locally. The floor is real in both places.

**One operational gotcha, for whoever runs this next:** the driver has to be
*inside* a container so the lake sits at the same absolute path the executors
see. That container runs as UID 50000 while `data/` is root-owned on the host,
so the results JSON must be written somewhere writable — the command below uses
`/tmp`. The measurements all completed; only the final write failed the first
time.

---

## What this changed in the pipeline

One thing: `spark.sql.shuffle.partitions` is no longer a hardcoded 4, because 4
spills 1.09 GB at this scale and AQE cannot undo it.

Everything else the benchmark confirmed rather than changed — the broadcast
hint, the pre-join filter, the partition column, native hashing — and the one
technique we went looking for an excuse to adopt (salting) turned out to be
unnecessary in both places it might plausibly have gone.

That ratio is worth stating plainly: five experiments, one code change. The
benchmark still pays for itself, because the four confirmations are now evidence
rather than assumption, and because the next person to raise `n_accounts`, add a
join, or upgrade Spark can run `make bench` and see what moved.

Section 5a is the one addition that arrived the other way round. The dedup
lookback was a correctness fix, not an optimisation — it was going in whatever
it cost. What the measurement decided was the *bound*: 7 days rather than
unbounded, at single-digit percent rather than a scan that grows with history.
Measuring after you have committed to a change is still worth doing when the
number picks a parameter.

## Reproducing

```bash
make datagen CONFIG=config/datagen.stress.yaml
PYTHONPATH=src python -m pipeline data/raw_stress data/lake_stress
make bench                                    # ~15 min: one Spark application per variant
ONLY=broadcast-vs-shuffle,shuffle-partitions make bench    # just those two
```

The CSV-vs-parquet arms need a parquet twin of the same data — same seed, so
the rows are identical:

```bash
sed -e 's|dir: data/raw_stress|dir: data/raw_stress_parquet|' \
    -e 's|batch_format: csv|batch_format: parquet|' \
    config/datagen.stress.yaml > /tmp/stress_parquet.yaml
make datagen CONFIG=/tmp/stress_parquet.yaml
```

`LAKE=` and `RAW=` override the inputs.

Section 5a is not part of `make bench` — it times whole `process_all` runs
rather than individual queries, so there is no event-log stage to read. It needs
a stress dataset whose replays arrive late, then Silver run twice over one
Bronze:

```bash
sed -e 's|dir: data/raw_stress|dir: data/raw_stress_late|' \
    -e 's|duplicate_replay_delay_days: 0|duplicate_replay_delay_days: 1|' \
    config/datagen.stress.yaml > /tmp/stress_late.yaml
make datagen CONFIG=/tmp/stress_late.yaml
```

then call `pipeline.silver.process_all` with `dedup_lookback_days=0` and `=7`
against the same Bronze, deleting Silver and quarantine between arms, on an
idle machine. Run the pair twice: the row counts are deterministic and settle
the correctness question on their own, but a sub-10% wall-time gap needs the
arms to separate across repeats before it means anything.

On the standalone cluster, with the driver inside a container so the lake is at
the path the executors see:

```bash
docker compose up -d spark-master spark-worker
docker compose run --rm \
  -e SPARK_MASTER=spark://spark-master:7077 \
  -e ONLY=broadcast-vs-shuffle,shuffle-partitions \
  spark-worker \
  'cd /opt/airflow/project && PYTHONPATH=src python -m bench \
     data/lake_stress data/raw_stress /tmp/perf_cluster.json'
```

## Known gaps

- **No warm-up pass.** Each variant is a cold JVM. Fair between arms, noisy in
  absolute terms — see the wall-time caveat at the top.
- **One worker.** The cluster pass proves the harness and the plan-level numbers
  carry across a real network, but says nothing about how any of this scales
  across many executors.
