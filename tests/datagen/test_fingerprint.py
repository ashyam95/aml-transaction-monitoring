"""A checked-in fingerprint of the generated data.

The project promises "same config + same seed -> byte-identical data". Nothing
enforced that across a *change*: the determinism test regenerates twice in one
process and compares, which passes happily even if a refactor or a dependency
upgrade shifted every value.

This pins the actual bytes. It is deliberately a characterization test — it
records what the generator produces today, so any change to that output has to
be a decision someone makes and updates here, rather than a side effect nobody
noticed. It is also the canary for the numpy/pandas pins in requirements.txt:
NumPy does not guarantee `Generator` stream stability across releases, and this
is what would catch an upgrade that silently rewrote the dataset.

If this fails after an intentional change: regenerate, review the data diff,
re-measure anything docs/aml_rules.md quotes, and update the constants below.
"""

import hashlib

import pandas as pd

from datagen.config import config_from_dict, load_config
from datagen.profiles import dev_profile
from datagen.simulator import Simulator

# (sha256 prefix of the transactions CSV, rows, labels, corruptions)
DEV_FINGERPRINT = ("5b6c2be25d8716ef9052e7422588f64a", 1099, 4, 71)
FULL_FINGERPRINT = ("86885ab14c3f5639d81481885683025e", 41332, 16, 315)


def fingerprint(config) -> tuple[str, int, int, int]:
    result = Simulator(config).run()
    # CSV rather than a pandas hash: the serialized form is what actually lands
    # on disk and is stable to read in a diff when this test fails.
    payload = result.transactions.to_csv(index=False).encode()
    return (
        hashlib.sha256(payload).hexdigest()[:32],
        len(result.transactions),
        len(result.labels),
        len(result.corruptions),
    )


def test_pandas_is_pinned_for_this_fingerprint():
    """The hash is only meaningful against the pinned serializer."""
    assert pd.__version__.startswith("3.0."), (
        f"pandas {pd.__version__} may serialize differently; see requirements.txt"
    )


def test_dev_profile_output_is_unchanged():
    assert fingerprint(config_from_dict(dev_profile())) == DEV_FINGERPRINT


def test_full_config_output_is_unchanged():
    assert fingerprint(load_config("config/datagen.yaml")) == FULL_FINGERPRINT
