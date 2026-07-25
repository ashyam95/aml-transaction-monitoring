"""Airflow test bootstrap.

AIRFLOW_HOME must be set before any airflow import configures itself, so it
happens at conftest import time. The sqlite metadata DB migrates once and is
cached between runs (.airflow/ is gitignored).
"""

import os
import subprocess
import sys
from pathlib import Path

import pytest

AIRFLOW_HOME = Path(__file__).resolve().parents[2] / ".airflow"
os.environ.setdefault("AIRFLOW_HOME", str(AIRFLOW_HOME))
os.environ.setdefault("AIRFLOW__CORE__LOAD_EXAMPLES", "False")


@pytest.fixture(scope="session", autouse=True)
def airflow_db():
    pytest.importorskip("airflow")
    if not (AIRFLOW_HOME / "airflow.db").exists():
        AIRFLOW_HOME.mkdir(exist_ok=True)
        subprocess.run(
            [sys.executable, "-m", "airflow", "db", "migrate"],
            check=True,
            capture_output=True,
            text=True,
        )
