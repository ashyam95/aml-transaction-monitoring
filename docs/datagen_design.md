# Synthetic Data Generator — Design

The generator (`src/datagen/`) is step 0 of the pipeline: it produces the raw
daily transaction batches that Bronze ingests, plus a sealed **ground-truth
answer key** used only for evaluation. It replaces the PaySim dataset so that
we get real timestamps, internally consistent balances, guaranteed presence of
every AML typology we detect, and exact labels for rule precision/recall.

---

## Goals

1. **Realistic background traffic** — behavior is coherent per account over
   time, driven by personas, not by making individual rows look plausible.
2. **Known suspicious activity** — AML typologies are injected as scripted
   mini-simulations and recorded in a ground-truth file the pipeline never reads.
3. **Known bad data** — a corruption pass simulates extract failures and logs
   exactly which rows it damaged, so quarantine behavior is testable end-to-end.
4. **Full reproducibility** — a single master seed makes every run
   byte-identical. Same config + same seed → same data, always.
5. **Configurable at every level** — dataset profiles (`dev`, `full`, `stress`)
   are just different YAML files.

---

## Architecture: a four-stage pipeline

```
config (YAML + seed)
        │
        ▼
┌───────────────┐   ┌──────────────────┐   ┌───────────────────┐   ┌──────────────────┐
│ 1. Accounts   │──►│ 2. Background    │──►│ 3. Scenario       │──►│ 4. Corruption    │
│ (persona mix) │   │ traffic (per-day │   │ injection (AML    │   │ pass (bad data,  │
│               │   │ persona draws)   │   │ typologies)       │   │ logged)          │
└───────────────┘   └──────────────────┘   └───────────────────┘   └──────────────────┘
        │                                          │                        │
        ▼                                          ▼                        ▼
   accounts.csv                          ground_truth/labels        ground_truth/corruptions
                                                       │
                                                       ▼
                                         daily batch CSVs (what Bronze sees)
```

A `Simulator` orchestrates the stages and a `Ledger` stamps consistent
before/after balances on every transaction in timestamp order.

---

## Design pattern: Strategy + Registry, composed by a pipeline

The generator has exactly three axes of variation, and each one is a family of
interchangeable behaviors — which is the textbook case for the **Strategy
pattern**:

| Axis | Strategy ABC | Concrete strategies |
|---|---|---|
| How an account behaves | `PersonaStrategy` | `SalariedWorker`, `SmallMerchant`, `CasualUser`, `DormantMule` |
| What suspicious pattern to inject | `ScenarioStrategy` | `Structuring` (first), `Layering`, `VelocityBurst`, `Draining` |
| How data gets damaged | `CorruptionStrategy` | `NullFields`, `DuplicateTxn` (first), then negative amounts, bad timestamps, unknown accounts, balance breaks |

Each family is discovered through a **registry** (`@register` decorator), so
the YAML config selects strategies *by name* — adding a new persona or
typology means writing one class and one config entry, with no `if/elif`
chains anywhere. This is the Open/Closed principle in its most practical form:
the roadmap (3 more scenarios, 4 more corruptions) lands as pure additions.

Two supporting decisions:

- **Dependency-injected randomness.** No strategy ever calls a global RNG.
  An `RngFactory` derives named, independent child streams from the master
  seed (`rng.stream("personas")`, `rng.stream("scenario:structuring:3")`).
  This makes determinism a testable property and keeps streams isolated:
  adding a scenario cannot shift the random draws of background traffic.
- **The Simulator is a plain pipeline, not a framework.** It wires the stages
  together in order. No singletons, no globals, no inheritance hierarchies
  deeper than one ABC. Patterns considered and rejected: Builder (config
  dataclasses already carry construction), Observer (no event consumers),
  full agent-based simulation loop (overkill — personas don't react to each
  other; per-day independent draws are enough for this data's purpose).

---

## Output schema

### Transactions (daily batch CSVs — the only thing Bronze sees)

| Column | Type | Notes |
|---|---|---|
| `txn_id` | str (UUID) | duplicated by the duplicate-txn corruption |
| `event_ts` | timestamp | full timestamp; fixes PaySim's hour-integer gap |
| `txn_type` | str | `TRANSFER`, `PAYMENT`, `CASH_IN`, `CASH_OUT`, `DEBIT` |
| `amount` | decimal | log-normal draws per persona |
| `orig_account` / `dest_account` | str | null for the external side of cash txns |
| `orig_name` / `dest_name` | str | fake PII — exists to be masked in Silver |
| `orig_balance_before/after` | decimal | stamped by the Ledger, internally consistent |
| `dest_balance_before/after` | decimal | ditto |
| `channel` | str | `mobile`, `atm`, `branch`, `web` |
| `currency` | str | mostly one; occasional others |

### Customers (`customers.csv` — the KYC dimension)

`customer_id, name, date_of_birth, address, national_id, phone, email,
occupation, risk_rating, kyc_verified_on`

This table exists for pipeline reasons, not decoration: it makes the PII
registry non-trivial (a dozen sensitive fields with different masking
strategies), gives referential-integrity checks a real chain to verify
(transactions → accounts → customers), provides a second broadcast-join
dimension, and carries the `risk_rating` real AML alert scoring keys on.
A customer owns 1–3 accounts (`accounts_per_customer` knob), which later
enables cross-account structuring detection that naive per-account rules miss.

### Accounts (`accounts.csv` — the account dimension)

`account_id, customer_id, account_number, name, persona, opened_on, region,
opening_balance`

`account_id` is the compact surrogate join key; `account_number` is the
IBAN-style real-world identifier — PII that Silver must mask. The
distinction is deliberate.

**Faker policy.** PII (names, addresses, national IDs, phones, emails,
occupations, IBANs) comes from Faker, confined to the customer builder and
seeded from the master seed via a dedicated stream. Two guardrails protect
reproducibility: Faker is pinned exactly in `requirements.txt` (its output
for a given seed changes between releases), and date fields are computed
from numpy streams, never Faker's date helpers (those are relative to
"today" and would produce different data on different run dates).

### Ground truth (never read by the pipeline)

- `ground_truth/labels.csv` — one row per injected scenario:
  `scenario_id, scenario_type, account_ids, txn_ids, params_json`
- `ground_truth/corruptions.csv` — one row per damaged record:
  `txn_id, corruption_type, field`

The evaluation step joins detections against `labels.csv` for per-rule
precision/recall, and asserts that every row in `corruptions.csv` landed in
quarantine with the right `failure_reason` — and that no clean row did.

---

## Personas

Each account gets a persona plus per-account jitter (its own Poisson λ,
log-normal amount params, active hours, counterparty pool), so two salaried
workers look similar but never identical.

| Persona | Behavior sketch |
|---|---|
| `salaried_worker` | monthly salary credit on payday — the same amount every month, arriving from outside the bank — then daily small debits, a few bill payments, low balance volatility |
| `small_merchant` | many small inbound payments daily (**the skewed keys** for Spark salting work), periodic supplier payouts, cash deposits |
| `casual_user` | sparse, irregular, small amounts |
| `dormant_mule` | near-zero background activity; reserved as raw material for scenarios — quiet is realistic for laundering accounts |

**The modelled world has an outside.** Not every credit has a matching debit
in this bank: a salary, an ATM deposit, a wire from another institution all
arrive as `CASH_IN` with a null `orig_account` (the mirror of `CASH_OUT`,
which has a null `dest_account`). Salary was originally a `TRANSFER` out of a
randomly chosen customer account, and that one shortcut caused two very
different failures. Economically the world could not fund itself — the
"employer" usually could not afford the wage, so the Ledger dropped 26% of all
background transactions and left half the accounts under $50 by month end.
Analytically it poisoned detection: a drained mule kept being picked as
somebody's employer and emitted a four-figure outbound days later, breaking
the silence R4 keys on. Cash entering from outside fixes both, and each
worker's salary is now drawn once per account rather than redrawn monthly,
because a salary is a number you *have*.

Default mix keeps ≥98% of transactions clean — mirroring reality, where well
under 1% of volume is connected to anything reportable. False positives on
innocent accounts (e.g. a merchant whose deposits resemble structuring) are a
feature, not a bug: they feed the threshold-rationale discussion in
`docs/aml_rules.md`.

---

## Scenarios (AML typologies)

Scenarios run *on top of* background traffic, using dormant mules or hijacking
normal accounts. Injected rows are indistinguishable in the data itself — only
the ground-truth file knows.

| Scenario | Script | Params (all knobs) |
|---|---|---|
| `structuring` | k deposits each 80–99% of the reporting threshold within a rolling window | `min_txns`, `max_txns`, `amount_band`, `window_hours` |
| `layering` | placement deposit → chain of fast forwards through quiet accounts (each hop 90–99% of what it received) → cash-out | `min_depth`, `max_depth`, `forward_fraction`, `max_hop_delay_minutes`, `placement_band` |
| `velocity_burst` | quiet account suddenly receives a flood of small deposits in one day (amounts far below threshold — no structuring collision) | `burst_txns`, `burst_hours`, `amount_mean`, `amount_sigma` |
| `draining` | scenario-injected accumulation over the first ~60% of the sim, one 96–99% transfer out, then silence | `accumulation_txns`, `accumulation_amount_band`, `drain_fraction` |

Every scenario emits a `GroundTruthLabel` carrying the exact parameters drawn,
enabling sensitivity analysis later (e.g. recall vs. detection threshold).

**Self-funding rule.** The Ledger drops any transaction that would overdraw
its origin account, so every scenario must fund itself: layering forwards less
than each hop received, and deposit-only scenarios are unaffected. Draining
cannot be sized in advance at all — the drain sets an `amount_fraction`
instead of an `amount`, and the Ledger resolves it against the balance
actually on hand when the transfer lands. Predicting that balance at injection
time was a real bug: background spending ate the margin, the Ledger dropped
the drain as an overdraft, and the label survived to claim a transaction that
was never written. `verify_labels` now refuses to return a result whose labels
outlive their transactions, and `tests/datagen/test_ground_truth_integrity.py`
is the regression check.

---

## Corruption pass (bad data)

Runs last, over the assembled transaction list, mimicking real extract
failures. Each corruption type has its own rate knob and logs every row it
touches.

| Corruption | Failure it mimics | Quarantine check it feeds |
|---|---|---|
| `null_fields` | flaky extract nulls a required field | not-null checks |
| `nonpositive_amount` | sign-handling bug (negative or zero amount) | range checks |
| `future_timestamp` | clock or parsing bug pushes `event_ts` 1–10 years out | timestamp sanity checks |
| `unknown_account` | one side points at a nonexistent account | referential integrity |
| `balance_break` | after-balance no longer ties out with the amount | balance consistency |
| `duplicate_txn` | a row is replayed with the same `txn_id` | dedup logic |

Corruptions apply in config order, `duplicate_txn` last so replayed rows copy
already-corrupted state. Roadmap: truncated "bad file day" batches (a
file-level corruption that belongs in the writer, not the row pass).

**Design rule:** with `protect_scenarios: true` (default), corruption never
touches scenario transactions, so injected typologies stay detectable.
Deliberately flipping it off — a corrupted structuring txn that gets
quarantined and therefore *missed* by detection — is a documented edge case,
not an accident.

---

## Configuration (the knobs)

Everything lives in `config/datagen.yaml`:

```yaml
seed: 42                      # master knob — same seed, byte-identical data
simulation:
  start_date: 2026-01-01
  n_days: 30
  n_accounts: 500
reporting_threshold: 200000   # shared with detection config
customers:
  accounts_per_customer:      # distribution, must sum to 1.0
    1: 0.80
    2: 0.15
    3: 0.05
persona_mix:                  # must sum to 1.0 (validated)
  salaried_worker: 0.55
  small_merchant: 0.15
  casual_user: 0.25
  dormant_mule: 0.05
scenarios:
  structuring:
    count: 5
    min_txns: 3
    max_txns: 8
    amount_band: [0.80, 0.99]
    window_hours: 24
corruption:
  protect_scenarios: true
  rates:                      # per-row probability, per corruption type
    null_fields: 0.002
    duplicate_txn: 0.001
output:
  dir: data/raw
```

Named profiles are just alternate files: `datagen.dev.yaml` (tiny, for fast
tests), `datagen.full.yaml` (10M+ rows for the Spark story),
`datagen.stress.yaml` (heavy merchant skew).

---

## Testing approach (TDD)

The suite in `tests/datagen/` is written before the implementation and
encodes the contracts above:

- **Determinism** — same seed → identical output, at the RNG-stream level and
  the full end-to-end level.
- **Persona contracts** — e.g. a salaried worker emits a salary credit on
  payday; all amounts positive.
- **Scenario contracts** — structuring amounts land inside the band, within
  the window, and the label's `txn_ids` exactly cover the injected rows.
- **Corruption contracts** — every damaged row is logged, protected rows are
  never touched.
- **Separation** — the transaction table carries no ground-truth column;
  labels only exist in the answer-key files.

Rule of development: no generator code lands without a failing test first.
`make test` runs the suite.
