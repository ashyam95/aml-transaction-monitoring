# Why distributed work costs what it costs

Every performance surprise in Spark comes from one fact: **your data is not on
one machine.** It is split into chunks spread across workers, and each worker
only sees its own chunk. Everything expensive follows from that.

The numbers here are measured on this repo's stress dataset — 2.88M rows,
10,000 accounts, 90 days — by `make bench`, which reads them out of Spark's own
event log. `docs/performance.md` is the full write-up; this note is the
"why".

---

## Shuffle: the thing you are actually paying for

A **shuffle** is moving rows between machines so related rows end up together.
If you want to group by account, every row for `ACC000042` has to physically
arrive on the same machine first.

That means: write to local disk, send over the network, read back, and usually
sort. It is by far the most expensive thing a distributed job does, and almost
every operation that "looks at more than one row at a time" needs one — joins,
`groupBy`, `distinct`, window functions, `orderBy`.

The mental shortcut: **narrow** operations (`select`, `where`, `withColumn`)
touch one row at a time and need no shuffle. **Wide** operations need rows to
meet each other, and pay.

**Spill** is the failure mode underneath it. If the data a task is shuffling
doesn't fit in memory, Spark writes it to disk and reads it back. Spill is where
"it was fine yesterday" becomes "it takes an hour" — you crossed a memory
threshold and started paying disk. Our sort-merge arm spilled **1.09 GB**.

---

## Two ways to join, and why the choice matters so much

A join matches rows from two datasets on a key. There are two strategies.

**Sort-merge join** shuffles *both* sides by the join key so matching rows land
on the same machine. Correct for any size, and you move everything.

**Broadcast join** applies when one side is small: send a whole copy of it to
every machine. Each machine then matches locally, and the big side never moves.

The analogy worth keeping: you have 10 million letters to sort and a list of
10,000 valid addresses. Sort-merge is every sorter mailing letters around until
each postcode is in one room. Broadcast is photocopying the address book and
handing one to each sorter. Nobody moves any letters.

Measured on this repo's Silver referential-integrity join (2.88M transactions
against 10k accounts, the join in `silver._failure_reasons`):

| | broadcast | sort-merge |
|---|---:|---:|
| Data shuffled | **0 B** | 545.4 MB |
| Spilled to disk | **0 B** | 1.09 GB |
| Stage time | 4.2s | 19.2s |

Same answer, 4.6x the time, and the spill is the real story.

**The trap:** the small side is collected *to the driver* before being shipped
out. Broadcasting something genuinely large doesn't run slowly — it kills the
driver with an OOM. Spark's default cutoff (`spark.sql.autoBroadcastJoinThreshold`)
is 10 MB for exactly this reason, and raising it is how people turn a slow job
into a crashing one.

**Also worth knowing:** Spark decides this automatically when it can see the
size. It cannot, reliably, when the small side is the result of upstream
filtering or a source without statistics — which is when an explicit
`F.broadcast()` hint earns its place, as it does in `silver.py`.

---

## Skew: when the work is spread unevenly

A shuffle spreads rows by hashing the key. That only balances if the keys are
roughly evenly distributed. When one key holds a large share of the data, one
task gets a large share of the work — 15 tasks finish in seconds, one grinds for
an hour, and your job takes an hour.

**Skew hides in totals.** A stage of 1s, 1s, 1s, 30s has the same total as four
of 8s, and only the first has a problem. That is why the harness reports
`skew_ratio` — slowest task over median — instead of just stage time.

The usual real-world causes are boringly consistent: null keys, placeholder
values like `"UNKNOWN"`, and one mega-customer.

**Salting** is the classic fix: give the hot key artificial sub-keys so it
becomes several medium ones.

- *For a join:* bucket the left side into `(key, 0..N)` and replicate the right
  side into every bucket. You pay by scanning the right side N times.
- *For a `groupBy`:* there is no small side to replicate, so you aggregate per
  `(key, salt)` and then fold the partials together. The second pass is cheap
  because it runs over one row per `(key, salt)`.

Both are in `bench/experiments.py`, and both are proven equivalent to the
unsalted version by tests — a faster arm that computes something else is not an
optimisation.

**Derive the salt from a stable column, never `rand()`.** A random salt is
re-drawn when a task is retried, so a recomputed partition can land in a
different bucket than the one its peers joined against — silently dropping or
duplicating rows on exactly the failure path nobody tests.

### When salting actually pays — three measurements

We measured three plausible-looking candidates. Salting helped exactly one, and
the reason it didn't help the other two is the useful part.

**A `groupBy` on a hot key doesn't need it.** `PAYMENT` is 78.65% of Silver, yet
aggregating 2.86M rows by `txn_type` produces **4.9 KB** of shuffle. Spark
combines map-side first, so each partition sends one pre-aggregated row per key
and the hot key never travels. Salting it added a second shuffle stage and made
things 10x heavier and slower. **An associative `groupBy` is immune to key skew
by construction.**

**A join on a key that isn't actually hot doesn't need it either.** We expected
merchant skew in R2's account self-join and found none: 10,000 accounts over
2.9M rows leaves the biggest at ~0.05%. Merchants have ~10x a casual user's
rows, but **relative** imbalance is not **absolute** dominance, and only the
latter breaks a shuffle. (R2 also filters `amount >= 10000` first, cutting
2,856,991 rows to 1,392 — the `where` before the join is worth more than any
join strategy.)

**A join on a genuinely hot key needs it badly.** Same 78.65% key, joined rather
than aggregated, so nothing can combine map-side and all 2.2M PAYMENT rows must
travel:

| | spill | worst skew | time |
|---|---:|---:|---:|
| plain sort-merge | 911.4 MB | **3727.0x** | 15.7s |
| salted, 16 buckets | **0 B** | **9.6x** | 11.4s |

One task did 3,727 times the median task's work. Salting removed the spill
entirely and cut 28% off the time, for 16 MB of extra shuffle.

**The generalisable rule:** salting pays when a dominant key travels through a
shuffle that cannot combine map-side — in practice, joins rather than
aggregations. Check the distribution first; salting a key that isn't hot is pure
overhead, and that is measurable rather than a matter of taste.

**And check what your engine already does.** Adaptive Query Execution (on by
default since Spark 3.2) detects skewed shuffle partitions at runtime and splits
them itself — it removed the 911 MB spill above without anyone writing code. A
lot of salting advice online predates it. Hand-written salting still wins where
AQE can't reach, but it is no longer the first thing to try.

---

## Partitioning: not reading what you don't need

The cheapest work is work you skip. Silver is written partitioned by `batch_id`,
so each day lands in its own directory. A query filtered to one day reads one
directory instead of 90:

| | full scan | one batch |
|---|---:|---:|
| Rows read | 2,856,991 | **32,363** |
| Stage time | 0.68s | **0.08s** |

This is **not an index** — it is directory layout, and the filter is applied
while listing files, before any data is read.

**Choosing the column is the whole skill.** Partition by something people
actually filter on, with enough rows per value to be worth a file. Date is the
usual right answer. Partitioning by a high-cardinality column (transaction ID,
customer ID) produces the **small files problem**: millions of tiny files, each
with per-file overhead, and a file listing that costs more than the scan.

---

## Language boundaries: native expressions vs Python UDFs

`F.sha2(...)` is a native expression. Spark compiles it into generated JVM code
that runs where the data already lives.

A Python UDF cannot be. Every row is serialized out of the JVM, sent to a Python
worker process, computed, and sent back. Same hash, same salt, same output:

| | native `sha2` | Python UDF |
|---|---:|---:|
| Stage time over 2.86M rows | 1.6s | 5.5s |

No shuffle in either — this is pure per-row overhead. The fix, in order of
preference: use a native function; if none exists, use a **pandas UDF**, which
ships batches via Arrow instead of row-by-row; only then a plain Python UDF.

---

## What to actually do when planning real work

1. **Know the size of both sides before choosing a join.** Small dimension →
   broadcast. Verify it is genuinely small; broadcasting collects to the driver
   first.
2. **Look at the task-time distribution, not the stage total.** The total hides
   the one task doing all the work.
3. **Assume skew on anything customer-, merchant-, or status-shaped** — and on
   nulls. Then check whether it is real before defending against it.
4. **Partition on what people filter by**, usually date. Too granular drowns you
   in small files; too coarse prunes nothing.
5. **Filter and project before the wide operation.** The cheapest shuffle is the
   one that carries fewer rows and fewer columns. In this repo, R2's
   `min_amount` filter cuts 2.86M rows to 1,392 *before* its join — which is why
   that join never needed tuning at all.
6. **Stay in native expressions** unless you truly need Python.
7. **Measure, and re-measure after upgrades.** Half the tuning advice you'll
   read predates AQE.

---

## In this repo

| Concept | Where |
|---|---|
| Broadcast hint on a small dimension | `src/pipeline/silver.py` (`_failure_reasons`) |
| Time-bounded self-join, filtered first | `src/pipeline/detection.py` (`rule_layering`) |
| Partitioned write | `src/pipeline/silver.py` (`.partitionBy("batch_id")`) |
| Native hashing | `src/pipeline/silver.py` (`_mask`) |
| The experiments and salting implementations | `src/bench/experiments.py` |
| Reading cost out of the event log | `src/bench/metrics.py` |
| Measured results | [`../performance.md`](../performance.md) |

Related: [Spark: local vs cluster](spark-local-vs-cluster.md) for the
driver/executor topology these costs are paid on, and [Window functions &
detection](window-functions-and-detection.md) for why the detection rules shuffle
the way they do.
