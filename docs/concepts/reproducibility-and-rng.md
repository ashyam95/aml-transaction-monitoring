# Reproducibility & randomness

## The idea

Computers don't produce randomness; a pseudo-RNG is a deterministic
algorithm seeded with a starting number. Same seed → same sequence, on any
machine, forever. That "weakness" is precisely what a data generator wants:
`seed: 42` in `config/datagen.yaml` yields byte-identical data on every
run, so tests can assert exact outcomes and any bug report ("seed 42, day
12") is reproducible by anyone.

## Independent named streams (the part most projects get wrong)

One *global* RNG shared by everything is reproducible but fragile: every
component pulls from the same sequence, so adding a single draw anywhere
shifts every draw after it — the whole dataset silently changes.

`src/datagen/rng.py` avoids this: `RngFactory` derives an **independent
stream per unit of work**, named like `"background:ACC000123:2026-01-05"`
or `"scenario:structuring:0"`. Each name is hashed into a child seed, so a
stream's sequence depends only on the master seed and its own name. Add a
fifth scenario, reorder corruption passes — nobody else's draws move.
`test_stream_order_does_not_matter` pins this property.

## Hidden inputs break reproducibility

Determinism means output is a function of *declared* inputs only. Two
real cases handled in this repo:

- **Faker versions**: the same seed produces different fake names across
  Faker releases, so `requirements.txt` pins it exactly.
- **"Today"**: Faker's date helpers are relative to the current date — a
  hidden input that would make the same seed produce different data
  tomorrow. `src/datagen/customers.py` computes all dates from numpy
  streams anchored to the configured `start_date` instead.

## Statistical vs cryptographic randomness

Everything above is *statistical* RNG (numpy): built for simulation speed
and reproducibility — i.e. **predictability**. Security contexts need the
opposite: unpredictability. When Silver masks PII with salted SHA-256
(Phase 1b), the salt comes from a cryptographic source (Python's
`secrets`, via an environment variable) and is never derived from the
simulation seed and never committed. Using a seeded statistical RNG for a
salt would make the "masking" reversible by anyone who reads the config.
