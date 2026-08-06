# Reconciliation & evaluation — proving the pipeline, not trusting it

## Reconciliation: control totals

The oldest data-integrity idea in finance: at every hand-off, totals must
tie out. Here (`src/pipeline/reconciliation.py`), per batch:

- **rows**: `bronze = silver + quarantine` — checkable *only because*
  quarantine never drops rows (see
  [quality-gates-and-quarantine.md](quality-gates-and-quarantine.md)).
- **amounts**: `sum(bronze) = sum(silver) + sum(quarantine)` — rows weren't
  just all delivered somewhere, their *values* weren't mutated in transit.

The pair matters: row counts catch loss, amount sums catch alteration.
A pipeline that passes both has proven routing-without-tampering, batch by
batch, and the report table is the audit artifact a regulator would ask for.

### What control totals cannot see

That last paragraph is true and was, for months, quietly misleading — so it is
worth being precise about what "proven" covers.

A control total proves rows were **routed** rather than altered. It says
nothing about **which side** of the split they were routed to. Consider a
duplicated transaction:

```
one row accepted + its replay rejected   →  silver 1, quarantine 1
both copies accepted                     →  silver 2, quarantine 0
```

`bronze = silver + quarantine` holds in both. So do the amount sums. The
second line is a transaction counted twice by every balance and velocity rule,
and reconciliation reports a clean bill of health.

This was not hypothetical here. Silver's dedup was scoped to a single batch
file, cross-file replays were landing in Silver twice, and every reconciliation
run passed. The check that was supposed to prove nothing went wrong was
structurally incapable of noticing.

So there is a third identity:

- **unique**: no `txn_id` appears twice in Silver (`duplicates_ok`).

The general lesson is the useful part. **A conservation law cannot detect a
misclassification.** Totals that balance tell you the accounting is consistent,
not that it is right, and the failures they miss are precisely the ones where
something moved between categories rather than in or out. Whenever a pipeline
splits rows into buckets, the totals check needs a companion that looks at
*which bucket*.

There is a cost dimension too, and it decides where the check lives. Silver's
dedup lookback is bounded to a few days because an unbounded one costs ~31% of
Silver's runtime against ~9% bounded — and that gap grows with every day of
history, since an unbounded check re-reads more of the table each run while
what it is looking for stays the same size. A bounded check is the right call
per batch. But bounded means *incomplete*, and an incomplete check that fails
silently is the worst of both. Hence the split:

| | scope | frequency | cost |
|---|---|---|---|
| dedup lookback | last N days | every batch | cheap, and incomplete |
| uniqueness check | whole table | once per run | affordable *because* it is once |

That is the same hybrid shape as streaming-with-a-nightly-batch: a fast bounded
check where latency matters, a complete slow one where it does not, and the
slow one exists to tell you what the fast one let through.

## Evaluation: scoring against sealed ground truth

`src/pipeline/evaluation.py` is the only component permitted to open
`ground_truth/` — the answer key the generator wrote and the pipeline never
saw. It computes per-rule **recall** (of the accounts the injected scenarios
say must alert, how many did) and **precision two ways**:

- **raw** — flagged accounts that are this rule's own targets;
- **scenario-aware** — flagged accounts involved in *any* injected scenario.

The gap between them is information, not noise. Full-scale run: R4 draining
shows raw precision 0.30 but scenario-aware **1.0** — every "false" positive
is a layering intermediary whose forward genuinely is a near-total drain.
That's a cross-rule hit on a suspicious account, exactly the multi-rule
corroboration real AML scoring rewards. R3's 0.57 raw, by contrast, contains
genuinely organic false alerts — the kind that real threshold-tuning
discussions (Phase 2's `aml_rules.md`) are about.

## Why this design generalizes

Most pipelines can only test *plumbing* (rows in = rows out). Because the
data source is a simulator with an answer key, this one tests *judgment*:
did detection find what was hidden? The pattern — inject known signal,
seal the key, score the system against it — is how mature AML programs
validate their monitoring (scenario testing / above-the-line testing), and
it's equally the pattern for evaluating any detection or ML system.

## Pitfalls

- Letting anything upstream of evaluation read the answer key: one import
  of ground truth in a transform silently turns scoring into leakage.
- Reporting a single precision number when categories of "false" positives
  differ in meaning — the two-way split keeps the honest distinction.
- Reconciliation without quarantine: if bad rows are dropped, the row
  identity can't distinguish "validated away" from "lost."
