"""Ready-made config profiles.

`dev_profile` is the tiny, fast profile used by the test suites (both
datagen's own and the pipeline's, which uses the generator as its fixture
factory). Callers mutate the returned dict freely — each call returns a
fresh copy.
"""

from __future__ import annotations

import copy

_DEV = {
    "seed": 7,
    "simulation": {"start_date": "2026-01-01", "n_days": 7, "n_accounts": 40},
    "reporting_threshold": 200000,
    "customers": {"accounts_per_customer": {1: 0.7, 2: 0.2, 3: 0.1}},
    "persona_mix": {
        "salaried_worker": 0.5,
        "small_merchant": 0.2,
        "casual_user": 0.2,
        "dormant_mule": 0.1,
    },
    "scenarios": {
        "structuring": {
            "count": 1,
            "min_txns": 3,
            "max_txns": 8,
            "amount_band": [0.80, 0.99],
            "window_hours": 24,
        },
        "layering": {
            "count": 1,
            "min_depth": 2,
            "max_depth": 4,
            "forward_fraction": [0.90, 0.99],
            "max_hop_delay_minutes": 30,
            "placement_band": [0.5, 2.0],
        },
        "velocity_burst": {
            "count": 1,
            "burst_txns": [15, 30],
            "burst_hours": 12,
            "amount_mean": 3.5,
            "amount_sigma": 0.6,
        },
        "draining": {
            "count": 1,
            "accumulation_txns": [4, 8],
            "accumulation_amount_band": [0.1, 0.4],
            "drain_fraction": [0.96, 0.99],
        },
    },
    "corruption": {
        "protect_scenarios": True,
        "rates": {
            "null_fields": 0.02,
            "nonpositive_amount": 0.01,
            "future_timestamp": 0.01,
            "unknown_account": 0.01,
            "balance_break": 0.01,
            "duplicate_txn": 0.01,
        },
    },
    "output": {"dir": "data/raw"},
}


def dev_profile() -> dict:
    return copy.deepcopy(_DEV)
