from datetime import date

import pytest

from datagen.config import ConfigError, config_from_dict, load_config

from conftest import small_config_dict


def test_loads_repo_config():
    cfg = load_config("config/datagen.yaml")
    assert cfg.seed == 42
    assert cfg.n_accounts == 500
    assert cfg.start_date == date(2026, 1, 1)
    assert cfg.reporting_threshold == 200000
    assert "structuring" in cfg.scenarios


def test_valid_dict_roundtrip(small_config):
    assert small_config.n_days == 7
    assert small_config.protect_scenarios is True
    assert small_config.corruption_rates["null_fields"] == 0.02


def test_persona_mix_must_sum_to_one():
    d = small_config_dict()
    d["persona_mix"]["salaried_worker"] = 0.9
    with pytest.raises(ConfigError, match="persona_mix"):
        config_from_dict(d)


def test_rejects_non_positive_counts():
    d = small_config_dict()
    d["simulation"]["n_accounts"] = 0
    with pytest.raises(ConfigError, match="n_accounts"):
        config_from_dict(d)


def test_rejects_corruption_rate_out_of_bounds():
    d = small_config_dict()
    d["corruption"]["rates"]["null_fields"] = 1.5
    with pytest.raises(ConfigError, match="null_fields"):
        config_from_dict(d)
