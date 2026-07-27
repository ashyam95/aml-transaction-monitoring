"""Who an account can transact with, without materialising the answer.

The obvious way to give each account its counterparties is a dict of lists:

    others = {a.account_id: [c for c in accounts if c.account_id != a.account_id]
              for a in accounts}

That is O(n²) in both time and memory — 500 accounts is 250k references and
fine, 20,000 accounts is 400 million and does not finish. It was the wall
between this generator and a dataset big enough for performance work to mean
anything.

The list is only ever indexed by a random draw, and it is just `accounts` with
one element removed, order preserved. So the same element can be found by
arithmetic instead of by building the list: draw an index into a sequence one
shorter, and skip over the excluded position.

Crucially this consumes the RNG identically and returns the identical element,
so the generated dataset is byte-for-byte unchanged — `tests/datagen/
test_fingerprint.py` is what proves that rather than asserting it.
"""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np

from datagen.models import Account


@dataclass(frozen=True)
class Counterparties:
    """Every account except one, addressed by index rather than stored."""

    accounts: list[Account]
    exclude_index: int

    def __len__(self) -> int:
        return len(self.accounts) - 1

    def pick(self, rng: np.random.Generator) -> Account:
        drawn = int(rng.integers(0, len(self)))
        # Positions at or past the excluded one shift up by exactly one, which
        # is what removing that element from the list would have done.
        return self.accounts[drawn if drawn < self.exclude_index else drawn + 1]


def pools(accounts: list[Account]) -> dict[str, Counterparties]:
    """One pool per account: O(n) objects, each holding a shared list reference."""
    return {account.account_id: Counterparties(accounts, index) for index, account in enumerate(accounts)}
