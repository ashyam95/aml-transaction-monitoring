"""Named, independent RNG streams derived from one master seed.

Every component receives its stream by name (e.g. "background:ACC123:2026-01-05"),
so adding or reordering components never shifts anyone else's random draws —
the property that makes byte-identical regeneration possible.
"""

from __future__ import annotations

import hashlib

import numpy as np


class RngFactory:
    def __init__(self, seed: int):
        self._seed = int(seed)

    def stream(self, name: str) -> np.random.Generator:
        digest = hashlib.sha256(name.encode("utf-8")).digest()
        name_words = [int.from_bytes(digest[i : i + 4], "big") for i in range(0, 16, 4)]
        return np.random.default_rng(np.random.SeedSequence([self._seed, *name_words]))
