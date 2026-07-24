import pytest

from datagen.config import config_from_dict


def small_config_dict():
    return {
        "seed": 7,
        "simulation": {
            "start_date": "2026-01-01",
            "n_days": 7,
            "n_accounts": 40,
        },
        "reporting_threshold": 200000,
        "customers": {
            "accounts_per_customer": {1: 0.7, 2: 0.2, 3: 0.1},
        },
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
        },
        "corruption": {
            "protect_scenarios": True,
            "rates": {"null_fields": 0.02, "duplicate_txn": 0.01},
        },
        "output": {"dir": "data/raw"},
    }


@pytest.fixture
def small_config():
    return config_from_dict(small_config_dict())
