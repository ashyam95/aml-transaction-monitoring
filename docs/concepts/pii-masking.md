# PII masking with salted hashing

## The idea

Analysts downstream need to *join and group by* person-identifiers without
being able to *read* them. A cryptographic hash gives exactly that trade:
`sha256(salt + value)` is deterministic — the same customer hashes to the
same token everywhere, so joins and aggregations still work — but not
reversible into the original name.

## Why the salt, and why it must be secret

Plain `sha256(name)` is reversible in practice by a **dictionary attack**:
names come from a small, guessable space, so an attacker hashes every
plausible name and matches tokens. The salt — a long secret random string
mixed into every hash — makes precomputed tables useless. Which means the
salt is effectively a key: whoever holds it can rebuild the dictionary.

Hence the two rules in `src/pipeline/silver.py`:

- the salt comes from the environment (`AML_MASKING_SALT`), never from
  config or code, and is **never committed**;
- it must come from a **cryptographic** RNG (`secrets.token_hex`), never
  from the simulation seed — a salt derived from `seed: 42` would be
  readable straight out of `datagen.yaml`, making the masking decorative.
  (See [reproducibility-and-rng.md](reproducibility-and-rng.md) for the
  statistical-vs-cryptographic distinction.)

## The registry pattern

`config/pii_registry.yaml` lists every sensitive column, its masking
strategy, and its output name — and the masking step *reads that file* to
decide what to mask. Registry-as-config means the documentation cannot
drift from the behavior: adding a PII column to Silver without registering
it is impossible, because registration is what causes the masking.

## Limits worth knowing

- Hashing pseudonymizes; it does not anonymize. Behavior (amounts, timing,
  counterparties) can still re-identify someone — that's why access tiers
  and the quarantine's restricted status exist on top.
- Deterministic tokens allow linkage *by design* (that's the feature). If
  linkage itself is the risk, per-record salts or tokenization services
  replace hashing — at the cost of joinability.
- Rotating the salt re-keys every token and breaks joins across the
  rotation boundary; real programs plan rotations around that.
