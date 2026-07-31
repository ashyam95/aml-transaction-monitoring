from datetime import date

import pytest

from datagen.config import ConfigError, config_from_dict, load_config
from datagen.profiles import dev_profile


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
    d = dev_profile()
    d["persona_mix"]["salaried_worker"] = 0.9
    with pytest.raises(ConfigError, match="persona_mix"):
        config_from_dict(d)


def test_rejects_non_positive_counts():
    d = dev_profile()
    d["simulation"]["n_accounts"] = 0
    with pytest.raises(ConfigError, match="n_accounts"):
        config_from_dict(d)


def test_rejects_corruption_rate_out_of_bounds():
    d = dev_profile()
    d["corruption"]["rates"]["null_fields"] = 1.5
    with pytest.raises(ConfigError, match="null_fields"):
        config_from_dict(d)


def test_every_shipped_config_profile_loads():
    """A profile nobody runs in CI is a profile that quietly rots.

    Loading is cheap and catches the whole class of "someone edited the stress
    config and it no longer parses" — which would otherwise only surface when
    someone tried to generate a large world.
    """
    from pathlib import Path

    profiles = sorted(Path("config").glob("datagen*.yaml"))
    assert profiles, "no datagen configs found"
    for profile in profiles:
        config = load_config(profile)
        assert config.n_accounts > 0 and config.n_days > 0, f"{profile} has an empty world"
        assert config.scenarios, f"{profile} injects no scenarios — nothing to detect"


def test_batch_format_defaults_to_csv(small_config):
    assert small_config.batch_format == "csv"


def test_batch_format_is_read_from_the_output_block():
    from datagen.config import config_from_dict
    from datagen.profiles import dev_profile

    raw = dev_profile()
    raw["output"] = {"dir": "data/raw", "batch_format": "parquet"}
    assert config_from_dict(raw).batch_format == "parquet"
