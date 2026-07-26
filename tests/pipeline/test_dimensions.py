"""Publishing the account dimension is the moment the PII registry's promise comes due.

Transactions were masked in Silver from Phase 1b, but the dimensions stayed as
raw CSVs read only for referential checks — no analyst-facing copy existed, so
nothing had to be masked. A mart that joins account attributes creates that
copy, and these tests pin that it is created masked.
"""

import hashlib

import pytest
import yaml

from pipeline.dimensions import publish_accounts
from pipeline.events import RunLog

REGISTRY = "config/pii_registry.yaml"
SALT = "test-salt"


@pytest.fixture(scope="module")
def published(spark, lake, tmp_path_factory):
    out = str(tmp_path_factory.mktemp("dim") / "accounts")
    stats = publish_accounts(
        spark,
        accounts_csv=str(lake.raw_dir / "accounts.csv"),
        out_path=out,
        registry_path=REGISTRY,
        salt=SALT,
        run_log=RunLog(tmp_path_factory.mktemp("events") / "events.jsonl", run_id="dim-test"),
    )
    return {"df": spark.read.format("delta").load(out), "stats": stats, "path": out}


def test_every_registered_sensitive_column_is_masked_or_absent(published):
    """Driven by the registry, so a newly-flagged column is covered on declaration."""
    with open(REGISTRY) as f:
        registry = yaml.safe_load(f)
    sensitive = registry["tables"]["accounts"]["sensitive_columns"]
    columns = set(published["df"].columns)

    assert sensitive, "the registry lists no sensitive account columns — test is vacuous"
    for column in sensitive:
        assert column not in columns, f"{column} is registered sensitive but published in the clear"


def test_masked_outputs_are_salted_sha256(published, lake):
    row = published["df"].where("account_id = 'ACC000000'").collect()[0]
    source = next(a for a in lake.result.accounts if a.account_id == "ACC000000")
    assert row["name_hash"] == hashlib.sha256((SALT + source.name).encode()).hexdigest()


def test_join_keys_and_analytic_attributes_survive(published):
    columns = set(published["df"].columns)
    assert {"account_id", "customer_id", "persona", "region", "opened_on"} <= columns


def test_one_row_per_account(published, lake):
    df = published["df"]
    assert df.count() == len(lake.result.accounts)
    assert df.select("account_id").distinct().count() == df.count()


def test_republishing_is_idempotent(spark, published, lake, tmp_path_factory):
    before = published["df"].count()
    publish_accounts(
        spark,
        accounts_csv=str(lake.raw_dir / "accounts.csv"),
        out_path=published["path"],
        registry_path=REGISTRY,
        salt=SALT,
    )
    assert spark.read.format("delta").load(published["path"]).count() == before


def test_publish_narrates_itself(published):
    assert published["stats"]["rows"] > 0
    assert published["stats"]["masked_columns"]
