# AML Detection Rules

The four rules in `src/pipeline/detection.py`, what typology each one models,
why its thresholds are set where they are, how well it actually performs
against the answer key, and — the part most rule catalogues skip — how it can
be evaded.

Every number in the "measured" tables comes from
`data/lake/gold/evaluation_report.json`, produced by `make pipeline` on the
seeded default config (`config/datagen.yaml`, seed fixed). Re-running
reproduces them byte for byte.

## How a rule is defined here

A rule is a pure function `Silver -> candidates`:

```python
def rule_structuring(silver: DataFrame, params: dict, threshold: float) -> DataFrame
```

- **Input**: the whole Silver table (clean, typed, masked rows only — quarantined
  rows are never scored, so bad data can neither trigger nor suppress an alert).
- **params**: the rule's block from `config/detection.yaml`. Nothing is
  hard-coded in the function body; tuning is a config change, not a code change.
- **Output**: one row per account per rule **per episode**, with `window_start`,
  `window_end`, and an `evidence` JSON blob carrying the numbers that fired it —
  an investigator's first question is always "why did this alert?"

  An episode is a run of matches close enough together to be one pattern; the
  gap that separates them is the rule's own window (24h for structuring, 60
  minutes for layering, a day for velocity, the dormancy period for draining).
  This is what keeps the window honest: an account that structures in January
  and again in March raises two alerts, each bounded by its own deposits,
  rather than one alert claiming a two-month "24-hour pattern". A window that
  can span more than the rule ever looks at is evidence an investigator cannot
  act on, and `tests/pipeline/test_alert_windows.py` pins that invariant.

`RULES` in `detection.py` maps `rule_id -> (config key, function)`. Adding a
fifth rule means adding one function and one registry entry; `run_detection`
does not change.

The output is called **SAR candidates**, not SARs. A Suspicious Activity Report
is a legal filing a human compliance officer makes. Software produces
*candidates* for a human to investigate — and in a real bank, the vast majority
are closed without a filing.

---

## R1 — Structuring (smurfing)

**Typology.** Cash deposits deliberately kept just below the mandatory reporting
threshold, repeated, so no single deposit triggers a currency-transaction report.

**Logic** (`rule_structuring`): filter to `CASH_IN` in the band
`[0.80 × T, 1.00 × T)`, count them per destination account over a **24-hour
rolling range frame**, and flag accounts reaching `min_txns`.

```python
Window.partitionBy("dest_account")
      .orderBy(F.unix_timestamp("event_ts"))
      .rangeBetween(-params["window_hours"] * 3600, 0)
```

A *range* frame (not a *rows* frame) is what makes this a genuine 24-hour
window: it selects rows by their timestamp value, not by their position. Three
deposits inside an hour and three spread across a day both count; three spread
across a week do not.

**Thresholds** (`reporting_threshold: 200000`, `band: [0.80, 1.00]`,
`window_hours: 24`, `min_txns: 3`).

- The band's *upper* edge is the point of the rule: at or above `T` the deposit
  is reported anyway, so structuring lives strictly below it.
- The lower edge, 0.80, is the false-positive dial. Widen it to 0.5 and every
  legitimate large-cash business sweeps in.
- `window_hours: 24` must be **≥ the generator's injection window**, otherwise
  the pattern is planted in a window the rule never looks at. This is exactly
  the sort of silent miscalibration that makes a rule look "clean" in
  production while catching nothing.
- `reporting_threshold` must match `config/datagen.yaml`. A test asserts the
  two agree, because if they drift, R1 silently goes blind.

| Measured | Value |
|---|---|
| Expected accounts (labelled) | 5 |
| Flagged | 5 |
| Caught | 5 |
| Recall | 1.00 |
| Precision | 1.00 |

**Limitations.** Single-account only. Spread the same deposits across three
accounts belonging to one customer and R1 sees three innocent accounts — the
classic evasion, and why real systems also aggregate by customer, household,
and beneficial owner. A cross-account variant is on the roadmap backlog.
It is also threshold-brittle in the other direction: a launderer who knows the
band deposits at `0.79 × T`.

---

## R2 — Layering (pass-through)

**Typology.** Money arrives and is promptly forwarded on, leaving little
behind. The account is a hop in a chain, not a destination.

**Logic** (`rule_layering`): a **time-bounded self-join** of Silver against
itself — arrivals joined to departures on the same account, where the departure
is later, within `max_gap_minutes`, and for `85–100%` of what arrived.

The join is bounded on both sides on purpose. `min_amount: 10000` prunes the
build side before the join (small forwards are noise and would explode the join
cardinality), and the gap predicate keeps each arrival matched against a handful
of departures rather than every departure the account ever made. An unbounded
self-join on a busy account is quadratic — the standard way this rule kills a
cluster.

**Thresholds** (`forward_fraction: [0.85, 1.00]`, `max_gap_minutes: 60`,
`min_amount: 10000`).

- The fraction band encodes the launderer's cut: forward *almost* everything,
  keep a slice. Forwarding >100% would be a different pattern (commingling).
- 60 minutes encodes "promptly". Loosen to a day and ordinary treasury
  sweeps and payroll-then-rent behaviour start matching.

| Measured | Value |
|---|---|
| Expected accounts (labelled) | 14 |
| Flagged | 14 |
| Caught | 14 |
| Recall | 1.00 |
| Precision | 1.00 |

**Limitations.** Perfect scores here reflect a clean simulation, not a solved
problem. Real layering splits one arrival into many smaller departures,
inserts delays measured in days, and routes through accounts that also do
legitimate business. Each of those breaks one of the three predicates above.

---

## R3 — Velocity burst

**Typology.** An account suddenly transacting far more often than it ever has —
a dormant account woken up, or a mule going operational.

**Logic** (`rule_velocity`): daily counts per account, compared against the
account's own trailing baseline over `baseline_days` with a range frame ending
at `-1` (yesterday), so today never inflates its own baseline.

The baseline is a **true average over the days actually observed**, capped at
the window:

```python
F.coalesce(F.sum("daily_count").over(trailing), F.lit(0))
  / F.greatest(F.least(F.col("_history_days"), F.lit(params["baseline_days"])), F.lit(1))
```

Dividing by a fixed `baseline_days` instead was the original implementation and
it was wrong: a five-day-old account divided its five days of history by 30,
producing a near-zero baseline that *any* activity exceeded fivefold. That is
the **cold-start problem**, and it flagged 194 accounts on the first run —
against 4 that were actually labelled. `min_history_days: 3` is the second half
of the fix: a learning period during which an account is not judged at all.
Together they took candidates from 194 to single digits.

**Thresholds** (`baseline_days: 30`, `multiplier: 5`, `min_daily: 10`,
`min_history_days: 3`).

- `min_daily: 10` is an absolute floor so a quiet account going from 0.2 to 2
  transactions a day doesn't alert on a technically-true 10× ratio. Ratio rules
  need floors; this is the most common tuning mistake in behavioural detection.

| Measured | Value |
|---|---|
| Expected accounts (labelled) | 4 |
| Flagged | 6 |
| Caught | 4 |
| Recall | 1.00 |
| Precision | 0.67 |
| Scenario-aware precision | 0.83 |

**Reading the two precisions.** Raw precision counts every unlabelled account as
a false positive. *Scenario-aware* precision forgives an account that is
genuinely part of some injected scenario but was expected to trigger a
different rule — R2 and R3 legitimately overlap when a mule both bursts and
forwards. The gap between 0.67 and 0.83 is exactly that overlap; the remaining
gap to 1.00 is real false positives — busy merchants having an unusual day.

**Limitations.** This is the rule an analyst team would complain about. It is
also the one that behaves most like production reality: high recall, mediocre
precision, and the fix is not a better threshold but per-segment baselines
(a merchant and a salaried worker should not share one multiplier).

---

## R4 — Account draining

**Typology.** A single transfer takes essentially the whole balance, and then
the account goes quiet — the exit leg of a compromised or mule account.

**Logic** (`rule_draining`): flag a `TRANSFER` of ≥ `drain_fraction` of
`orig_balance_before`, then confirm dormancy with a **forward-looking range
frame**:

```python
Window.partitionBy("orig_account")
      .orderBy(F.unix_timestamp("event_ts"))
      .rangeBetween(1, params["dormancy_days"] * 24 * 3600)
```

Frames usually look backwards; this one looks *forwards*, counting meaningful
outbound activity in the next 7 days. Zero means the account went dark.

**Thresholds** (`drain_fraction: 0.95`, `min_drained_amount: 5000`,
`dormancy_days: 7`, `noise_floor: 500`).

- `noise_floor: 500` exists because background merchant-pull payments tail out
  around ~300 and would otherwise "break" dormancy on an account that is, for
  every practical purpose, silent. Without it the rule found nothing.
- The forward window has an honest consequence: **the last 7 days of the
  dataset cannot be judged**, because their future hasn't been ingested.
  Production systems handle this with a maturation lag (score day D on day D+7)
  and accept the detection delay.

| Measured | Value |
|---|---|
| Expected accounts (labelled) | 3 |
| Flagged | 10 |
| Caught | 3 |
| Recall | 1.00 |
| Precision | 0.30 |
| Scenario-aware precision | 1.00 |

**Reading these.** Raw precision 0.30 with scenario-aware precision 1.00 means
*every* extra flag was an account genuinely involved in an injected scenario —
and on the seeded dataset all seven are **layering accounts**, not draining
ones. That follows from the typologies overlapping rather than from a weak
threshold: a layering hop forwards 90–99% of what it just received, which *is*
one transfer taking nearly the whole balance, and when the chain ends the
account goes quiet. R4's definition is satisfied on its own terms. Not noise:
adjacency. Worth surfacing to an investigator, wrong to count as a hit for a
rule scored on drained mules.

---

## Quality gates as a detection surface

The quarantine is evaluated with the same rigour as the rules, against
`ground_truth/corruptions.csv`:

| Measured | Value |
|---|---|
| Rows corrupted | 394 |
| Rows quarantined | 394 |
| Recall | 1.00 |
| Precision | 1.00 |
| Per-reason match rate | 1.00 for all six corruption types |

Recall 1.00 means nothing bad slipped into Silver; precision 1.00 means nothing
good was thrown away. The per-reason rate is the stricter claim: each row was
quarantined for the *right* reason, not merely caught by some other check. See
[concepts/quality-gates-and-quarantine.md](concepts/quality-gates-and-quarantine.md).

## Tuning workflow

1. Edit the rule's block in `config/detection.yaml`.
2. `make pipeline` — detection rewrites the SAR table in full, and evaluation
   rewrites the report.
3. Compare recall and both precisions in
   `data/lake/gold/evaluation_report.json`.

Because the detection stage overwrites rather than appends, tuning is
non-destructive and repeatable — no partial state to clean up between attempts.

A real tuning cycle adds what this project cannot simulate: analyst dispositions.
Production teams tune on the alert-to-SAR conversion rate, not on synthetic
labels, and a rule producing 5,000 alerts a month at 2% conversion gets tightened
regardless of what any test set says.

## Honest scope

- Four typologies. Real programmes run dozens to hundreds.
- No customer-level or network-level aggregation — accounts are scored in
  isolation, which is why cross-account structuring evades R1 entirely.
- No risk scoring, no KYC-driven weighting (a cash-intensive business should
  raise the bar for R1; here it doesn't).
- No alert deduplication or case management: the same account bursting on
  consecutive days produces one row per rule per run, not a managed case.
- Rules only. No ML — deliberately. Rules are explainable to a regulator, which
  is why they remain the backbone of production AML even where models are
  layered on top for triage and prioritisation.
