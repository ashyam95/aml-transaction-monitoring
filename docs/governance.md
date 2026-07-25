# Data Governance

What this project does with sensitive data, what it deliberately does *not* do,
and how each local mechanism maps to the platform control a bank would use in
production.

Read this alongside [`data_dictionary.md`](data_dictionary.md) (the generated
inventory) and [`concepts/data-governance.md`](concepts/data-governance.md)
(why governance is designed this way at all).

## 1. Data classification

Three levels, applied per column in the data dictionary:

| Level | Meaning | Handling rule |
|---|---|---|
| **Restricted** | Directly identifies a person | Never leaves Bronze in the clear. Masked or dropped before Silver. |
| **Internal** | Transactional detail, not directly identifying | Readable by the pipeline and analysts. |
| **Derived** | Produced by the pipeline (hashes, lineage, detection output) | Safe to share; carries no raw identifier. |

The classification is **not** a spreadsheet. It is computed from
`config/pii_registry.yaml`, which is the same file the masking step reads at
runtime. A column can't be sensitive in the docs and unmasked in the pipeline,
because both statements come from one file.

### PII inventory

| Where | Sensitive columns | Status |
|---|---|---|
| `bronze.transactions` | `orig_name`, `dest_name` | Present in the clear — Bronze is the raw landing zone (see §2). |
| `silver.transactions` | none | Replaced by `orig_name_hash`, `dest_name_hash`. |
| `dim.customers` | `name`, `date_of_birth`, `address`, `national_id`, `phone`, `email` | Generated KYC dimension; not yet ingested into Silver. |
| `dim.accounts` | `account_number`, `name` | Read-only reference for the `unknown_account` check; never published. |

`dim.customers` and `dim.accounts` are registered *before* they are ingested.
That is intentional: the registry is an inventory of sensitive data in the
system, not a log of what the pipeline currently happens to touch. The
inventory leading the implementation is what makes it usable as a control.

## 2. Why raw PII exists in Bronze at all

Bronze stores what arrived, byte for byte, including names. This is a real
trade-off, not an oversight:

- **For**: Bronze is the audit trail. If a value is wrong, the raw value is the
  evidence. Masking on the way in means you can never prove what the source
  sent, and you can never re-derive a field whose rules changed.
- **Against**: it concentrates sensitive data in one place.

The resolution used by essentially every regulated data platform, and here: keep
Bronze raw, then make Bronze the **most tightly restricted tier in the system**.
Analysts do not read Bronze; the pipeline service identity does. Access narrows
as data becomes more useful — the opposite of the intuitive direction.

## 3. Masking policy

Implemented in `src/pipeline/silver.py::_mask`, driven entirely by
`config/pii_registry.yaml`:

- **Algorithm**: SHA-256 over `salt || value`.
- **Purpose**: preserve *joinability* (the same name always yields the same
  hash, so analysis on repeated counterparties still works) while removing
  readability.
- **Salt**: read from `AML_MASKING_SALT`, generated with `secrets.token_hex(32)`.
  It never comes from the simulation seed and is never committed. `resolve_salt()`
  raises rather than defaulting — a pipeline that "works" with a missing salt
  would silently publish a rainbow-table-breakable hash of every name.
- **Rotation**: rotating the salt invalidates every previously published hash.
  That is the correct behaviour for a compromised key and the reason a real
  deployment keeps the salt in a KMS/secret manager with a versioned rotation
  plan, not in an env var.

**Honest limitation.** A salted hash is pseudonymisation, not anonymisation.
Under GDPR it is still personal data: anyone holding the salt can confirm a
guessed name, and low-cardinality fields (a date of birth, a postcode) are
brute-forceable regardless of salt. It raises the cost of misuse; it does not
eliminate the obligation. Fields that need true anonymity need generalisation
or suppression, not hashing.

## 4. Quarantine policy

Bad rows are **quarantined, never dropped** — kept as raw strings with a
`failure_reason` (see the data dictionary for the vocabulary).

- **Retention**: quarantine is partitioned by `batch_id` like every other table,
  and holds the same raw PII Bronze does. It inherits Bronze's classification,
  which is easy to forget — a reject table is a common accidental PII leak,
  because it usually gets exported to whoever is chasing the data-quality issue.
- **Reconciliation**: `bronze = silver + quarantine`, in both row counts and
  amount sums, per batch (`src/pipeline/reconciliation.py`). Silent loss is a
  governance failure as much as an engineering one — "we don't know where those
  rows went" is not an answer a regulator accepts.
- **Remediation**: there is no re-ingest path yet. In production, quarantine is
  a *workflow*, not a graveyard: rows are fixed at source and replayed. The
  `replaceWhere` idempotency already in place is what makes that replay safe.

## 5. Access tiers — and the honest caveat

**There is no real access control in this project.** Everything runs as one
local user against files on a local disk. Nothing below is enforced by
software here. The tiers are stated because *designing* them is the governance
work, and the design is what transfers; only the enforcement mechanism is
missing.

| Tier | Who | Reads | Rationale |
|---|---|---|---|
| Raw | Pipeline service identity only | Bronze, quarantine, `ground_truth/` | Contains PII in the clear. No human default access. |
| Curated | Analysts, data scientists | Silver | Typed and masked — the widest useful surface. |
| Reporting | Investigators, compliance | Gold (SAR candidates, reconciliation, evaluation) | No raw identifiers; alert-level detail. |
| Restricted | Nobody in a real system | `data/ground_truth/*` | The answer key. Only `evaluation.py` reads it — see §7. |

### How each tier would actually be enforced

| Control here | Managed platform equivalent |
|---|---|
| Nothing — one local user | **S3 + IAM**: separate bucket prefixes per tier, IAM roles per tier, bucket policy denying `s3:GetObject` on the raw prefix to anything but the pipeline role |
| Nothing | **Databricks Unity Catalog**: catalog/schema grants, plus column masks and row filters so one table serves several audiences |
| Nothing | **BigQuery**: authorized views over the raw dataset, policy tags on PII columns with column-level ACLs |
| Nothing | **Snowflake**: dynamic data masking policies attached to columns, evaluated per role at query time |
| `AML_MASKING_SALT` env var | **KMS / Secrets Manager / Key Vault**, versioned, rotated, access-audited |

Note what the managed platforms have in common: masking is enforced **at read
time by the engine**, per role. This project masks at **write time**, which is
strictly simpler and strictly less flexible — a privileged investigator here
cannot unmask a name for a legitimate case, because the plaintext no longer
exists downstream. That is a real limitation of write-time masking, and the
reason production systems combine both: minimise what is written, and gate what
remains behind read-time policy.

## 6. Retention and time travel

- **Batches**: `data/raw/batches/*.csv`, one per processing date, kept for the
  simulated month.
- **Delta history**: every table keeps its transaction log, so any table can be
  read as of a prior version or timestamp. `make timetravel` reconstructs the
  SAR candidate list as it stood at an earlier version — the question "what did
  the analyst see when they made that call?" is answerable here, not just in
  principle. Defaults worth knowing: file retention is 7 days
  (`delta.deletedFileRetentionDuration`, enforced by `VACUUM`) and log retention
  30 days (`delta.logRetentionDuration`). Neither is tuned in this project;
  a real deployment sets both to the stated horizon.
- **The tension worth knowing**: time travel and deletion obligations pull in
  opposite directions. A GDPR erasure request is not satisfied by deleting a row
  from the current version while every historical version still contains it —
  and `VACUUM` is what actually removes the underlying files. So retention
  policy has to state a *history horizon* (how far back time travel works), and
  erasure has to run as a rewrite plus a `VACUUM` past that horizon. Delta's
  `DELETE` + `VACUUM` is the mechanism; the policy decision is the horizon.
- **Ground truth** (`data/ground_truth/`) has no production analogue — it exists
  because this data is synthetic.

## 7. Audit trail

Everything the pipeline does is recoverable after the fact:

| Artifact | What it answers |
|---|---|
| `batch_id`, `source_file`, `ingested_at` on every row | Where did this row come from and when? |
| Delta transaction log | What did this table look like at time T? |
| `userMetadata` stamped into every commit (`src/pipeline/lineage.py`) | Which run and which stage wrote version N, from which input file? |
| `ops.lineage` | The above, as a queryable table: one row per commit across every table. |
| `RunLog` JSONL events (`src/pipeline/events.py`) | What did each stage do on this run, with what counts? |
| Reconciliation report | Did every batch tie out, rows and amounts? |
| `failure_reason` per quarantined row | Why exactly was this row rejected? |
| `evaluation_report.json` | How well did detection perform, per rule? |

One identity spans all of it: a run's `run_id` tags every event in the JSONL log
*and* every Delta commit that run makes, so "what the run did" and "what the run
wrote" join. Under Airflow the DAG passes Airflow's own run id through, which
makes the trail end at an inspectable DAG run.

The gap: **no human identity anywhere**. `run_id` attributes a write to a
*process*, never to a person. Real audit requires an authenticated principal on
every action, and that is the same missing piece as §5 — no identity system, so
no attribution.

## 8. Ground-truth discipline

`data/ground_truth/labels.csv` and `corruptions.csv` are the answer key.
**Only `src/pipeline/evaluation.py` may read them.** No detection rule, no
quality gate, no Silver transformation touches them.

This is a governance rule with the same shape as a PII rule — a stated
constraint on which code may read which data — and it is the one place this
project enforces such a rule by structure rather than by policy: the answer key
is simply not passed into any function that could use it. That is the
"minimisation beats permission" principle in miniature, and it is why the
evaluation numbers in [`aml_rules.md`](aml_rules.md) mean anything at all.
