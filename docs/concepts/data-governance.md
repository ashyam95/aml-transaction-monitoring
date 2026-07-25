# Data Governance

*What it is, why "we have no IAM here" is still worth designing for, and why
the data dictionary in this repo is generated rather than written.*

## Policy vs mechanism

Governance is two different things that get called one name:

- **Policy** — the decisions. Which columns are sensitive. Who may read which
  tier. How long history is kept. What happens to a bad row.
- **Mechanism** — the enforcement. IAM roles, column masks, catalog grants,
  encryption, audit logs.

Policy is portable and mechanism is not. The decision "names must never reach
an analyst-readable table" is the same at a fintech startup and a global bank;
what changes is whether it is enforced by a Unity Catalog column mask, a
BigQuery policy tag, an S3 bucket policy, or — as here — by the transformation
simply not carrying the column forward.

This distinction is why a project without an identity system can still do real
governance work. [`docs/governance.md`](../governance.md) states every policy
and is explicit about which ones have no mechanism behind them locally. That
honesty is the point: an undocumented policy and an unenforced one fail
differently, and confusing the two is how organisations end up believing they
are compliant.

**In this repo:** enforced mechanisms are write-time masking
(`silver.py::_mask`), the required-salt check (`resolve_salt`), the quarantine
gate, and structural isolation of the answer key. Unenforced policies are all
four access tiers.

## Data minimisation beats permission

The strongest governance control is not "who is allowed to see this" but
"this no longer exists here".

Permission systems fail in ordinary ways: a role gets over-granted, a table is
copied into someone's scratch schema, a dashboard is shared with a wider group,
a support engineer exports a reject file to debug an issue. Every one of those
leaks data that is *present*. None of them can leak data that was never written.

That is why Silver replaces `orig_name` with `orig_name_hash` outright rather
than keeping both and restricting one. The strong version of the control is
structural.

The cost is real and worth stating: write-time removal is irreversible
downstream. A legitimate investigator here cannot unmask a counterparty name,
because the plaintext exists only in Bronze. Read-time masking (the managed-
platform approach) preserves that capability at the price of depending on the
permission system being correct. Mature platforms do both — minimise what is
written, gate what remains.

The same principle appears in this project in a non-PII form: the ground-truth
answer key is not passed into any detection function. Not "the rules are not
allowed to read the labels" — the rules are simply never handed them. A
constraint enforced by structure cannot be violated by someone who did not read
the policy.

## Classification, and why it belongs in code

A classification scheme (Restricted / Internal / Derived here; Public /
Internal / Confidential / Restricted in most corporate schemes) exists to turn
per-column judgement calls into a small set of handling rules.

Where it usually goes wrong is *location*. Classification typically lives in a
governance wiki, disconnected from the pipeline, and drifts from the day it is
written.

Here `config/pii_registry.yaml` is both the classification and the masking
configuration — the file the docs describe is the file the code executes. The
class of bug where a column is documented as masked but isn't cannot occur,
because there is only one statement, not two.

## Data dictionaries: generated, not written

**Is this how production systems do it?** Yes — the derivation part is exactly
how it works; the tooling is heavier.

A hand-maintained data dictionary has a predictable life: accurate for a month,
plausible for a year, actively misleading thereafter. Someone adds a column,
nobody edits the wiki, and eventually people stop trusting it — at which point
it is worse than nothing, because a wrong dictionary sends analysts down wrong
paths with confidence.

Production catalogs solve this by **deriving** documentation from live metadata
and letting humans add only what metadata cannot know:

| Tool | Where it reads structure from | Where humans add meaning |
|---|---|---|
| **dbt docs** | Compiled model DAG + warehouse schemas | `schema.yml` descriptions, versioned with the code |
| **Unity Catalog** | Table metadata as tables are created | `COMMENT` on columns; AI-suggested descriptions |
| **AWS Glue Data Catalog** | Crawlers over S3/RDS | Column comments, tags |
| **DataHub / OpenMetadata / Amundsen** | Ingestion connectors polling live systems | Ownership, glossary terms, descriptions |

The common shape: **structure is derived, semantics are curated, and the two
are stitched at build time.** Nobody types column names into a document twice.

`src/pipeline/catalog.py` is that pattern at small scale. It reads the schema
contract, the PII registry, the detection config, and the pipeline's own
constants (`AUDIT_COLUMNS`, `QUARANTINE_REASONS`, `SAR_COLUMNS`, `RULES`), and
emits `docs/data_dictionary.md`. Prose that metadata cannot supply — what a
quarantine reason *means*, what a rule looks for — lives next to the code it
describes, as constants and docstrings, so it is reviewed in the same diff as
the behaviour.

### The half people skip: the drift guard

Generating the file is only half the pattern. A generated file checked into a
repo goes stale the moment someone changes the source and forgets to
regenerate — the exact failure the generator was meant to prevent.

So `tests/pipeline/test_catalog.py` re-renders the dictionary and asserts it
matches the file on disk. Change a column, forget `make docs`, and CI fails.
This is the same technique as `terraform plan -detailed-exitcode`, `gofmt -l`
in CI, or checking in generated protobuf stubs with a verify step: **the
artifact is committed so it is reviewable in the diff, and a test proves it was
regenerated.**

An alternative is to generate at build time and never commit. That trades
reviewability for one less step — you can no longer see in a pull request that
a column changed classification. For a governance artifact, seeing that in
review is worth the extra command.

### What generation cannot give you

Ownership, freshness SLAs, upstream system-of-record, business definitions
("what counts as an active customer"), and lineage across tools. Those need
either human curation or a catalog that observes queries. A generated
dictionary is the floor, not the ceiling — but it is a floor that is always
correct, which a hand-written one never is.

## Where to look in this repo

| Concern | File |
|---|---|
| Policy statements, tiers, retention, honest gaps | [`docs/governance.md`](../governance.md) |
| Generated column-level inventory | [`docs/data_dictionary.md`](../data_dictionary.md) |
| Classification + masking config (one file, both jobs) | `config/pii_registry.yaml` |
| Masking implementation and salt handling | `src/pipeline/silver.py` |
| Dictionary generator | `src/pipeline/catalog.py` |
| Drift guard | `tests/pipeline/test_catalog.py` |

## Related notes

- [PII masking](pii-masking.md) — the hashing mechanics and why the salt is a key
- [Quality gates & quarantine](quality-gates-and-quarantine.md) — the reject
  path a governance review always asks about
- [Reconciliation & evaluation](reconciliation-and-evaluation.md) — proving no
  data was lost, which is a governance claim as much as a technical one
