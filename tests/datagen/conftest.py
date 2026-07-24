import pytest

from datagen.config import config_from_dict
from datagen.profiles import dev_profile


@pytest.fixture
def small_config():
    return config_from_dict(dev_profile())
