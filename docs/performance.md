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
| Runner | `local[2]` on a 4-core container |
| Shuffle partitions | 4 by default; 16 for the skew experiments |
| Measured action | a `noop` write, which computes every row and column without timing a disk sink |

**Read the byte counts, not the clock.** Bytes shuffled, bytes spilled, and the
task-time distribution are properties of the query plan — they hold wherever you
run it. Wall times on two executor threads are properties of this afternoon.
Where a wall time appears below it is there to show a direction, not a
throughput figure, and the honest caveat is that these have not yet been re-run
on the standalone cluster.

Each variant pays a cold JVM, so the comparison is fair, but no arm is warmed
up.

---

## 1. Broadcast vs sort-merge join

**The join:** `silver._failure_reasons` joins 2.86M transactions to the 10k-row
account dimension to check referential integrity. The pipeline hints it with
`F.broadcast()`.

| | broadcast | sort-merge |
|---|---:|---:|
| Data shuffled | **0 B** | 545.4 MB |
| Spilled to disk | **0 B** | 1.09 GB |
| Stage time | 4.0s | 18.5s |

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

## 2. Skew, and when salting is worth it

Three experiments, because the first two both said "don't bother" and the reason
differed each time. Skew means one key holds a large **share of the data**; in
this dataset that is `txn_type`, where `PAYMENT` is **78.65%** of Silver.

### 2a. `groupBy` on the hot key — salting makes it worse

| | shuffled | spill | worst skew | time |
|---|---:|---:|---:|---:|
| plain, AQE off | 4.9 KB | 0 B | 8.5x | 0.8s |
| salted two-stage, AQE off | 49.2 KB | 0 B | 15.0x | 1.2s |
| plain, AQE on | 4.9 KB | 0 B | **2.1x** | 0.7s |

2.86M rows produce **4.9 KB** of shuffle. That number is the whole explanation:
Spark aggregates map-side first, so each partition sends one pre-aggregated row
per key and the hot key never travels. There is no hot-key shuffle to fix, and
salting just adds a second shuffle stage — 10x the bytes for a slower result.

**An associative `groupBy` is immune to key skew by construction.** Salting one
is a solution to a problem the engine already solved.

### 2b. R2's account self-join — no hot key to begin with

| | shuffled | worst skew | time |
|---|---:|---:|---:|
| plain | 300.5 KB | 24.5x | 5.1s |
| salted | 508.9 KB | 20.3x | 4.5s |

We expected merchant skew here and there is none, for two compounding reasons.

Account keys are not hot: 10,000 accounts over 2.9M rows leaves the biggest at
roughly 0.05%. Merchants have ~10x a casual user's row count, but 10x of
almost-nothing is still almost-nothing — **relative** imbalance is not
**absolute** dominance, and only the latter breaks a shuffle.

And R2 filters `amount >= 10000` before joining, which cuts 2,856,991 rows to
**1,392**. The most effective optimisation in that rule is a `where` clause
placed before the join, which is worth more than any join strategy.

### 2c. The hot key in a *join* — salting wins decisively

Same 78.65% key, but joined to a category dimension instead of aggregated, with
broadcast disabled so it must sort-merge. Now there is nothing to combine
map-side, and every one of PAYMENT's 2.2M rows has to travel.

| | shuffled | spill | worst skew | time |
|---|---:|---:|---:|---:|
| plain sort-merge | 536.8 MB | 911.4 MB | **3727.0x** | 15.7s |
| salted (16 buckets) | 552.5 MB | **0 B** | **9.6x** | 11.4s |
| plain, AQE on | 536.8 MB | 0 B | 8.9x | 14.2s |

**One task did 3,727 times the median task's work** and spilled 911 MB doing it.
Salting spread that key over 16 buckets: the spill vanished entirely, the skew
ratio fell by 388x, and the job got 28% faster — for 15.7 MB of extra shuffle
from replicating the dimension.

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

## 3. Partition pruning

Silver is written `partitionBy("batch_id")`, one directory per day.

| | rows read | shuffled | time |
|---|---:|---:|---:|
| full scan (90 batches) | 2,856,991 | 3.4 KB | 0.68s |
| one batch | **32,363** | 498 B | **0.08s** |

88x fewer rows, and the filter is applied while *listing files* — the other 89
directories are never opened. Partitioning is directory layout, not an index,
and the skill is choosing a column people actually filter on with enough rows
per value to be worth a file.

---

## 4. Native expression vs Python UDF

Both arms compute the identical salted SHA-256 that `silver._mask` produces —
proven by a test, because timing two arms that compute different things measures
nothing.

| | shuffled | time over 2.86M rows |
|---|---:|---:|
| native `sha2` | 0 B | 1.7s |
| Python UDF | 0 B | 5.6s |

**3.3x, with no shuffle on either side.** The entire difference is serializing
every row out of the JVM to a Python worker and back. The preference order is
native expression → pandas UDF (Arrow batches) → plain Python UDF.

---

## What this changed in the pipeline

Nothing, and that is the finding worth stating plainly. Every measurement
confirmed a choice already in the code — the broadcast hint, the pre-join
filter, the partition column, native hashing — and the one technique we went
looking for an excuse to adopt (salting) turned out to be unnecessary in both
places it might have gone.

Writing the benchmark still paid for itself twice: it produced the evidence
behind those choices, and it produced a repeatable way to re-check them. The
next person to raise `n_accounts`, add a join, or upgrade Spark can run
`make bench` and see what moved.

## Reproducing

```bash
make datagen CONFIG=config/datagen.stress.yaml
PYTHONPATH=src python -m pipeline data/raw_stress data/lake_stress
make bench                       # ~6 min: one Spark application per variant
```

`LAKE=` and `RAW=` override the inputs. `SPARK_MASTER=spark://spark-master:7077`
sends the whole thing to the standalone cluster.

## Known gaps

- **Not yet re-run on the standalone cluster.** The plan-level numbers (bytes,
  spill, skew ratio) should carry over; the wall times will not.
- **No warm-up pass.** Each variant is a cold JVM. Fair between arms, noisy in
  absolute terms.
- **`spark.sql.shuffle.partitions` is 4** in the pipeline's own session, tuned
  for a laptop. At 2.9M rows on a real cluster that is far too low, and picking
  it properly is its own measurement.
