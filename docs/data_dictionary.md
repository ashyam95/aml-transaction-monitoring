<!-- GENERATED FILE — do not edit by hand.
     Source: config/schemas/bronze_transactions.json, config/pii_registry.yaml,
     config/detection.yaml, and the pipeline modules themselves.
     Regenerate with: make docs -->

# Data Dictionary

Generated from the schema contract, the PII registry, and the detection config — the same files the pipeline reads at runtime. It cannot describe a column the pipeline does not have, and CI fails if this file is stale. See [concepts/data-governance.md](concepts/data-governance.md) for why it is built this way.

**Classifications**

| Level | Meaning | Rule |
|---|---|---|
| Restricted | directly identifies a person | never leaves Bronze in the clear; masked or dropped in Silver |
| Internal | transactional detail, not directly identifying | readable by the pipeline and analysts |
| Derived | produced by the pipeline (hashes, lineage, detection output) | safe to share; carries no raw identifier |

## Tables

### `bronze.transactions`

Raw landing zone. Every business column is stored as a **string** — Bronze enforces the contract's column names and order, never its types, so a badly typed value survives as evidence instead of becoming a null.

| Column | Stored type | Classification | Notes |
|---|---|---|---|
| `txn_id` | string *(raw)* | Internal | declared `string` in the contract; required |
| `event_ts` | string *(raw)* | Internal | declared `timestamp` in the contract; required |
| `txn_type` | string *(raw)* | Internal | declared `string` in the contract; required |
| `amount` | string *(raw)* | Internal | declared `double` in the contract; required |
| `orig_account` | string *(raw)* | Internal | declared `string` in the contract; required unless `txn_type` = `CASH_IN` |
| `dest_account` | string *(raw)* | Internal | declared `string` in the contract; required unless `txn_type` = `CASH_OUT` |
| `orig_name` | string *(raw)* | Restricted | declared `string` in the contract; optional |
| `dest_name` | string *(raw)* | Restricted | declared `string` in the contract; optional |
| `orig_balance_before` | string *(raw)* | Internal | declared `double` in the contract; optional |
| `orig_balance_after` | string *(raw)* | Internal | declared `double` in the contract; optional |
| `dest_balance_before` | string *(raw)* | Internal | declared `double` in the contract; optional |
| `dest_balance_after` | string *(raw)* | Internal | declared `double` in the contract; optional |
| `channel` | string *(raw)* | Internal | declared `string` in the contract; required |
| `currency` | string *(raw)* | Internal | declared `string` in the contract; required |
| `batch_id` | string / timestamp | Derived | processing date of the batch this row arrived in; the partition key |
| `source_file` | string / timestamp | Derived | name of the source file the row was read from |
| `ingested_at` | string / timestamp | Derived | wall-clock time the ingest job wrote the row |

### `silver.transactions`

Typed, masked, validated. Only rows that passed **every** quality gate land here. Masked columns replace their source column outright, so no analyst-facing table ever holds the raw name.

| Column | Type | Classification | Notes |
|---|---|---|---|
| `txn_id` | string | Internal | cast per the contract |
| `event_ts` | timestamp | Internal | cast per the contract |
| `txn_type` | string | Internal | cast per the contract |
| `amount` | double | Internal | cast per the contract |
| `orig_account` | string | Internal | cast per the contract |
| `dest_account` | string | Internal | cast per the contract |
| `orig_name_hash` | string | Derived | `sha256_salted` of `orig_name`; the raw value is dropped, not carried forward |
| `dest_name_hash` | string | Derived | `sha256_salted` of `dest_name`; the raw value is dropped, not carried forward |
| `orig_balance_before` | double | Internal | cast per the contract |
| `orig_balance_after` | double | Internal | cast per the contract |
| `dest_balance_before` | double | Internal | cast per the contract |
| `dest_balance_after` | double | Internal | cast per the contract |
| `channel` | string | Internal | cast per the contract |
| `currency` | string | Internal | cast per the contract |
| `batch_id` | string / timestamp | Derived | processing date of the batch this row arrived in; the partition key |
| `source_file` | string / timestamp | Derived | name of the source file the row was read from |
| `ingested_at` | string / timestamp | Derived | wall-clock time the ingest job wrote the row |

### `silver.quarantine`

Rejected rows, kept as **raw strings** — the bad value is the evidence. Nothing is dropped, so row counts reconcile: `bronze = silver + quarantine`.

| Column | Type | Notes |
|---|---|---|
| `txn_id` | string *(raw)* | as received from Bronze |
| `event_ts` | string *(raw)* | as received from Bronze |
| `txn_type` | string *(raw)* | as received from Bronze |
| `amount` | string *(raw)* | as received from Bronze |
| `orig_account` | string *(raw)* | as received from Bronze |
| `dest_account` | string *(raw)* | as received from Bronze |
| `orig_name` | string *(raw)* | as received from Bronze |
| `dest_name` | string *(raw)* | as received from Bronze |
| `orig_balance_before` | string *(raw)* | as received from Bronze |
| `orig_balance_after` | string *(raw)* | as received from Bronze |
| `dest_balance_before` | string *(raw)* | as received from Bronze |
| `dest_balance_after` | string *(raw)* | as received from Bronze |
| `channel` | string *(raw)* | as received from Bronze |
| `currency` | string *(raw)* | as received from Bronze |
| `batch_id` | string / timestamp | processing date of the batch this row arrived in; the partition key |
| `source_file` | string / timestamp | name of the source file the row was read from |
| `ingested_at` | string / timestamp | wall-clock time the ingest job wrote the row |
| `failure_reason` | string | every failed check, joined with `;` (see reasons below) |

**Failure reasons**

| Reason | Meaning |
|---|---|
| `required_null` | a field the contract requires is null |
| `cast:amount` | amount is present but not castable to double |
| `cast:event_ts` | event_ts is present but not parseable as a timestamp |
| `nonpositive_amount` | amount is zero or negative |
| `future_timestamp` | event date is after the batch's processing date |
| `unknown_account` | an account id is absent from the accounts dimension |
| `balance_break` | before/after balances do not tie out with the amount |
| `duplicate_txn` | txn_id already seen, in this batch or in the previous 7 days; the first row is kept and replays rejected |

### `gold.sar_candidates`

One row per account per rule per **episode** — a run of matches close enough together to be one pattern, so `window_start`/`window_end` bound the transactions that actually fired rather than the account's whole history. An account that structures twice, weeks apart, raises two alerts. Rewritten in full on every detection run, so re-running is idempotent.

| Column | Notes |
|---|---|
| `account_id` | account the alert is raised against |
| `window_start` | earliest event timestamp in the matched pattern |
| `window_end` | latest event timestamp in the matched pattern |
| `evidence` | JSON of the numbers that triggered the rule (keys vary by rule) |
| `rule_id` | which rule fired |
| `detected_at` | wall-clock time of the detection run that produced the row |

**Rules and their thresholds** (from `config/detection.yaml`; `reporting_threshold` = 200,000)

| Rule | What it looks for | Thresholds |
|---|---|---|
| `R1_structuring` | >= min_txns cash deposits, each just under the reporting threshold, into one account inside a rolling window. | `band`=[0.8, 1.0], `window_hours`=24, `min_txns`=3 |
| `R2_layering` | an account receives funds and forwards nearly all of them within a short gap — the candidate is the pass-through account. | `forward_fraction`=[0.85, 1.0], `max_gap_minutes`=60, `min_amount`=10000 |
| `R3_velocity` | daily transaction count far above the account's trailing baseline. | `baseline_days`=30, `multiplier`=5, `min_daily`=10, `min_history_days`=3 |
| `R4_draining` | one transfer takes nearly the whole balance, then no meaningful outbound activity follows (dormancy, judged on what data exists so far). | `drain_fraction`=0.95, `min_drained_amount`=5000, `dormancy_days`=7, `noise_floor`=500 |

## Dimensions

### `dim.customers`

KYC dimension produced by the generator. Not yet ingested into Silver.

| Sensitive column | Classification | Handling |
|---|---|---|
| `name` | Restricted | PII — must be masked before any analyst-facing copy |
| `date_of_birth` | Restricted | PII — must be masked before any analyst-facing copy |
| `address` | Restricted | PII — must be masked before any analyst-facing copy |
| `national_id` | Restricted | PII — must be masked before any analyst-facing copy |
| `phone` | Restricted | PII — must be masked before any analyst-facing copy |
| `email` | Restricted | PII — must be masked before any analyst-facing copy |

### `dim.accounts`

Account dimension. Read directly from CSV for Silver's referential checks (account_id only, no PII), and published to `silver.accounts` with identifiers masked so the dbt marts can carry account attributes without holding one.

| Sensitive column | Classification | Handling |
|---|---|---|
| `account_number` | Restricted | masked to `account_number_hash` (sha256_salted) |
| `name` | Restricted | masked to `name_hash` (sha256_salted) |


## Operational tables

### `ops.lineage`

Provenance, derived from the Delta transaction log of every table the pipeline writes: one row per commit. Each write stamps its `run_id`, stage, and inputs into the commit itself (`userMetadata`), so this table is *reconstructed* from the logs rather than maintained alongside them. Rebuilt in full on every run.

| Column | Notes |
|---|---|
| `table` | logical table name, e.g. `silver.transactions` |
| `version` | Delta version this commit produced |
| `committed_at` | when the commit landed, read from the transaction log |
| `operation` | Delta operation recorded for the commit, e.g. `WRITE` |
| `run_id` | pipeline run that made the write |
| `stage` | pipeline stage that made the write (see `STAGES`) |
| `batch_id` | processing date the write belongs to; null for whole-table writes |
| `source_file` | input file the rows came from; null past Bronze |
| `rows_written` | `numOutputRows` from the commit metrics, when Delta recorded it |

**Stages that stamp provenance**

| Stage | What it writes |
|---|---|
| `bronze_ingest` | raw batch CSV -> bronze.transactions |
| `silver_split` | bronze.transactions -> silver.transactions + silver.quarantine |
| `detection` | silver.transactions -> gold.sar_candidates |
| `reconciliation` | control totals across layers -> gold.reconciliation |
| `dimension_publish` | accounts.csv -> silver.accounts, masked per the PII registry |
