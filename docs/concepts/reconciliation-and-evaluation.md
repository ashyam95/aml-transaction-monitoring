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
