# Streaming, and what "exactly-once" actually means

The batch pipeline walks a directory and ingests each file. The streaming one
waits for files to appear and ingests them as they do. Same rows, same Bronze
table — `tests/pipeline/test_streaming_bronze.py` pins that equivalence, because
if the two paths disagree there is no point comparing anything else.

Everything interesting is in the questions batch never had to answer.

---

## A stream is a query that never finishes

That single sentence explains most of the machinery. A batch job starts, reads
what exists, writes, and exits. Failure means "run it again". A streaming query
starts and *keeps going*, so it needs answers to things a batch job resolves by
simply not existing:

- Where did I get to? → the **checkpoint**
- What if I crash halfway? → **idempotent writes**
- How long do I wait for stragglers? → **watermarks** (Silver's problem, not
  Bronze's — see the gap at the end)
- When is "now" enough to act on? → **triggers**

## Triggers: three very different things called streaming

| Trigger | Behaviour | When you want it |
|---|---|---|
| `processingTime="2 seconds"` | fire every 2s, forever | a live feed |
| `availableNow=True` | drain what exists, then stop | scheduled catch-up |
| (none) | as fast as possible, forever | rarely — you'll saturate something |

`stream_bronze(once=True)` uses `availableNow`, which is also the only reason
the tests can assert anything without sleeping. It is worth knowing that
"streaming" in a job description often means the second row — a query that runs
every 15 minutes and exits is still Structured Streaming, and gets the
checkpointing and idempotency for free without a process to babysit.

**`maxFilesPerTrigger` is not optional.** Point a fresh query at a landing
directory holding 90 files and, without it, the first micro-batch reads *all
of them*. That is a batch job wearing a stream's clothes, and it is the first
thing that surprises someone watching a backlog drain.

---

## Exactly-once is two mechanisms, not one

This is the part most explanations skip, and it is why the phrase causes
arguments.

**1. Don't read it twice — the checkpoint.** The checkpoint directory records
which files the query has consumed. Restart the query and it resumes rather
than re-reading. Delete the checkpoint and it reprocesses everything, which is
exactly why `stream_demo` wipes the lake and the checkpoint together: a stale
checkpoint pointing at deleted data produces a query that sits there looking
broken while ignoring every file you feed it.

**2. Don't write it twice — transactional idempotency.** The checkpoint alone
is not enough. Consider the ordering:

```
micro-batch 7:  write data to Delta  ✅
                record progress      💥 driver dies here
restart:        checkpoint says batch 7 was never finished
                → micro-batch 7 runs again → data written twice
```

The delivery is at-least-once no matter what you do. What makes the *result*
exactly-once is the sink refusing the duplicate:

```python
frame.write.format("delta") \
    .option("txnAppId", "aml-bronze-stream") \
    .option("txnVersion", batch_number) \
    .mode("append").save(path)
```

Delta records the highest batch number accepted from that application id and
ignores anything at or below it. Re-running micro-batch 7 writes nothing;
micro-batch 8 still lands. Both halves are pinned by tests, including the
second one — an idempotency guard that quietly rejects *everything* after the
first write would pass a naive test.

**So: exactly-once is a property of the sink, not of the stream.** A stream
writing to a sink without transactional support (a plain filesystem, most REST
APIs) cannot give it to you no matter what the framework claims. This is the
single most useful thing to know when someone asks whether their pipeline is
exactly-once: ask what it writes to.

---

## `foreachBatch` is the bridge, and the trap

Inside `foreachBatch`, each micro-batch arrives as an ordinary **static**
DataFrame. Batch code runs unchanged. That is genuinely useful — it is how
Bronze's logic is shared between the two paths, and how you use operations
Structured Streaming does not support directly.

The trap is that the *meaning* of an operation silently narrows. An aggregate,
a window, a `dropDuplicates` that meant "across the whole table" in batch now
means "within this micro-batch". Nothing errors. The numbers are just quietly
scoped to an arbitrary slice of time.

Bronze is immune because it only attaches audit columns — there is no
cross-row logic to narrow.

## The dedup question, and the answer nobody wanted

Silver's dedup is `row_number()` over a window partitioned by `txn_id`, keeping
the first occurrence and quarantining replays as `duplicate_txn`. Put that
inside `foreachBatch` and it dedups **within a micro-batch only**. A duplicate
split across two micro-batches — the same `txn_id` arriving in Monday's file
and again in Tuesday's — sails through, and the quarantine reason that exists
precisely to catch it never fires.

So the plan was to pick a streaming strategy that matched the batch path:

| Approach | Cost |
|---|---|
| `dropDuplicatesWithinWatermark` | needs an event-time watermark; drops rather than quarantines, losing the evidence |
| Delta `MERGE` on `txn_id` | correct against the whole table, but a join per micro-batch |
| Accept micro-batch scope | fast, and weaker than the batch path |

Before picking, one question was worth asking: **can this project's data even
tell these three apart?** It could not. `duplicate_txn` appends a copy carrying
the same `txn_id`, and the delivery date was looked up *by* `txn_id`, so both
copies always landed in the same file. Every strategy in that table scores
identically on input like that. The choice would have been taste presented as
evidence.

Fixing the generator (`duplicate_replay_delay_days`) and re-running the
**batch** pipeline answered the question by dissolving it:

```
duplicate_replay_delay_days = 0     duplicate_replay_delay_days = 1
injected duplicates : 6             injected duplicates : 6
quarantined as dup  : 6             quarantined as dup  : 1
MISSED              : []            MISSED              : 5 ← in Silver twice
```

`process_batch` filters Bronze to one `batch_id` *before* the window runs. The
batch path was never table-scoped either. The reference implementation had the
bug the streaming design was trying to avoid, and it had it in production-shaped
code for months.

**Zero loss still held the whole time.** `bronze == silver + quarantine` is
true whether a replay is rejected or accepted — one row rejected and one row
accepted sum the same either way. A totals check cannot see a row that went to
the wrong side of the split, which is worth remembering the next time a
reconciliation number is offered as proof that a pipeline is correct.

### What the fix looks like

`previously_seen()` collects the `txn_id`s from the previous
`DEDUP_LOOKBACK_DAYS` days and left-joins them in. Two details carry the weight:

**Read the seen-set from Bronze, not from Silver.** `process_batch` overwrites
its own partition, so it can be re-run — after a failure, or to pick up a
contract change. If the check read its own output, the second run would find
the first run's rows and quarantine transactions it had already accepted.
Bronze records what *arrived*, and that does not change when Silver is rebuilt.
This is the streaming instinct — never let a query's output become its input —
applied to a batch job.

**Bound the window, and bound it on the partition column.** An unbounded check
re-reads all of Bronze every batch, so its cost grows with history while what
it is looking for does not. Both bounds compare `batch_id` as a plain string;
`YYYY-MM-DD` sorts chronologically, so the planner prunes to at most
`lookback_days` partitions instead of scanning and filtering. Seven days
comfortably covers a p99 delivery lag of three. A replay older than the window
is missed, deliberately, and a test states it rather than leaving it to be
found.

That is the same shape as a watermark: a bounded amount of the past, kept
because keeping all of it costs more every day. The difference is only that a
watermark bounds *state* and this bounds a *scan*.

### And so the streaming choice makes itself

The batch fix is a bounded lookback join against Bronze. Inside `foreachBatch`,
a micro-batch is a static DataFrame and Bronze is a Delta table — so the same
query runs unchanged. There is no third strategy to invent, and no gap between
the two paths to explain away.

---

## Where lateness comes from, and how to pick a watermark

For a long time this project could not demonstrate any of the event-time
machinery, for an embarrassing reason: **the lag between when a transaction
happened and when it arrived was exactly zero, for every row.** The generator
put each row in the batch for its own event date. A watermark that never has to
wait is a watermark you cannot evaluate.

`late_arrival` fixes that. It moves **only** the delivery date — which daily
file a row appears in — and never touches `event_ts`. That separation is the
whole point, and it is enforced by a test: enabling late arrival must leave the
transaction facts byte-identical, because every rule reads event time over full
history. A batch pipeline genuinely cannot tell the difference. A stream can,
because a stream cannot look ahead.

Do not confuse it with the `future_timestamp` corruption, which pushes the
event *ahead* of its batch and is a data defect. Late arrival leaves the event
alone and delivers it *behind*, and is perfectly valid data arriving slowly.
Opposite directions, opposite meanings.

### Choosing the watermark from data, not from taste

The window comes from the business — R1's 24 hours is the typology, not a
tuning knob. The **watermark is yours**, and you pick it by measuring. At
`rate: 0.15, max_delay_days: 4` on the default profile:

```
  0 day(s)  43,117  85.38% ███████████████████████████████████████████████████
  1 day(s)   4,060   8.04% ████
  2 day(s)   1,947   3.86% ██
  3 day(s)     925   1.83% █
  4 day(s)     451   0.89%

  p50 = 0d   p95 = 2d   p99 = 3d   max = 4d
```

Each extra day is about half as likely as the one before — heavy-tailed, like
real lateness (a retry, a slow partner file, a phone offline all weekend). A
*uniform* delay would put p99 at the maximum and make this a non-question,
which is why the distribution shape matters more than it looks.

Reading the table as a DE would: **a 3-day watermark (p99) drops 0.89% of
rows.** That is now a decision with a number attached rather than a guess — and
the follow-up question is what happens to those rows, not whether to accept
them. Here the answer is the hybrid: the nightly batch job has no watermark, so
it sees everything the stream let go.

**Late data is not quarantine.** Quarantine holds rows that are *wrong* — bad
types, broken balances, missing required fields. A late row is perfectly
correct data that missed a deadline. Giving it a `failure_reason` alongside
`nonpositive_amount` would conflate a producer problem with an infrastructure
one, and would wrongly keep valid rows out of Silver.

## In this repo

| Concept | Where |
|---|---|
| Replay a batch feed as a stream | `src/pipeline/replay.py` |
| Atomic landing (temp name + rename) | `replay._emit_atomically` |
| Streaming Bronze, checkpointed | `src/pipeline/streaming.py` |
| Idempotent micro-batch write | `streaming.write_micro_batch` |
| Watch it run | `make stream` |
| Late arrival, and the lag it creates | `datagen.simulator.delivery_dates` |
| Equivalence with the batch path | `tests/pipeline/test_streaming_bronze.py` |

One last thing the replay module encodes, because it bites everyone once:
**a file source will read a partially written file.** It lists a directory and
reads what it finds; it has no idea a writer is midway through a 40 MB copy.
Write under a temporary name and rename — rename within a filesystem is atomic,
so the file appears complete or not at all. Spark also ignores names beginning
with `.` or `_`, so the partial file is invisible while it is being written.
