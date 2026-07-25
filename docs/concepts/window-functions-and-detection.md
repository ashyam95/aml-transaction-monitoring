# Window functions & event-time detection

## The idea

Detection rules are questions about an account's behavior *over time*, not
about single rows: "how many near-threshold deposits in the last 24 hours?",
"how does today compare to this account's last 30 days?". SQL/Spark window
functions answer these without collapsing the data — every row gets a value
computed over a *frame* of related rows (its account's recent history), and
the row survives to be judged individually.

## Row frames vs range frames — the distinction that matters here

- `rowsBetween(-3, 0)` — "this row and the 3 before it," counted in *rows*.
- `rangeBetween(-86400, 0)` — "everything within 24h before this row,"
  measured in the *ordering value* (here `unix_timestamp(event_ts)`).

Detection needs **range frames**: "3 deposits inside 24 hours" is a
statement about time, not row position. A row frame silently changes meaning
as data density changes; a range frame doesn't. All four rules in
`src/pipeline/detection.py` use range frames:

| Rule | Frame | Question it asks |
|---|---|---|
| R1 structuring | trailing 24h per `dest_account` | count + sum of near-threshold deposits |
| R3 velocity | trailing `baseline_days` *days* per account (excluding today: `rangeBetween(-30, -1)`) | today's count vs the trailing average |
| R4 draining | **forward** frame: `rangeBetween(1, dormancy_seconds)` | any meaningful outbound *after* the drain? |
| R2 layering | (no window — a time-bounded self-join) | did what arrived leave again, promptly and almost whole? |

R2 shows the boundary of window functions: relating *two different rows on
two different accounts' legs* (money in → money out) is a join, not a frame.
Bounding the join (`min_amount`, max gap) is what keeps a self-join of a
transactions table from exploding quadratically.

## Design choices worth defending in review

- **Thresholds live in config, mirrored against the generator's scenario
  knobs, with an agreement test.** If `reporting_threshold` drifted between
  the two, injected structuring would become invisible to R1 — the test
  makes that class of bug impossible to commit.
- **Floors alongside ratios** (R3's `min_daily`, R4's `min_drained_amount`):
  a ratio alone flags a sparse account going 0.2 → 2 transactions. Real AML
  tuning always pairs a relative trigger with an absolute one.
- **Noise floors acknowledge the background** (R4's `noise_floor`): "dormant"
  accounts still show small pulled payments; dormancy means no *meaningful*
  outbound, not literal silence.
- **Detection is a full-table overwrite, not incremental** — re-running is
  idempotent by construction. Incremental detection (only new batches) is a
  Phase 4 streaming concern, with watermarks doing what the full scan does
  here.

## The bug the ground truth caught

First implementation of R4 missed its target: two scenarios (structuring and
draining) had picked the *same* mule account, so the structuring deposits
inflated the balance and the "drain" was no longer 95% of anything. The fix
was in the *generator* — scenarios now claim disjoint target accounts — plus
a raised noise floor after discovering that "dormant" mules receive
merchant-pulled payments. Ground truth doesn't just verify detection; it
debugs the world model itself.
