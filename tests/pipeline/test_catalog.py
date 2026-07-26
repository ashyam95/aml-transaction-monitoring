"""The data dictionary is generated from metadata, never hand-written.

These tests pin the two properties that make a generated catalog worth having:
it describes what the pipeline actually runs on, and the copy checked into
docs/ cannot silently drift away from it.
"""

from pathlib import Path

import pytest

from pipeline import catalog
from pipeline.bronze import AUDIT_COLUMNS
from pipeline.detection import RULES
from pipeline.lineage import LINEAGE_COLUMNS, STAGES
from pipeline.silver import QUARANTINE_REASONS

ROOT = Path(__file__).resolve().parents[2]
CONTRACT = ROOT / "config" / "schemas" / "bronze_transactions.json"
REGISTRY = ROOT / "config" / "pii_registry.yaml"
DETECTION = ROOT / "config" / "detection.yaml"


@pytest.fixture(scope="module")
def rendered() -> str:
    return catalog.build_dictionary(CONTRACT, REGISTRY, DETECTION)


def test_documents_every_contract_column(rendered):
    for column in catalog.load_contract(CONTRACT):
        assert f"`{column['name']}`" in rendered
        assert column["type"] in rendered


def test_audit_columns_are_documented(rendered):
    for column in AUDIT_COLUMNS:
        assert f"`{column}`" in rendered


def test_masked_columns_are_restricted_and_absent_from_silver(rendered):
    silver = catalog.section(rendered, "silver.transactions")
    assert "orig_name_hash" in silver, "the masked output column must be documented"
    # No table row may *be* the raw column (it may be referenced in a note).
    assert "| `orig_name` |" not in silver, "the raw PII column must not survive into Silver"
    bronze = catalog.section(rendered, "bronze.transactions")
    assert catalog.RESTRICTED in bronze, "raw PII in Bronze must be classified Restricted"


def test_every_registered_sensitive_column_is_classified(rendered):
    registry = catalog.load_registry(REGISTRY)
    for table in registry["tables"].values():
        for column in table.get("sensitive_columns", []):
            assert f"`{column}`" in rendered, f"{column} is in the PII registry but not the dictionary"


def test_quarantine_reasons_come_from_the_pipeline(rendered):
    quarantine = catalog.section(rendered, "silver.quarantine")
    for reason, explanation in QUARANTINE_REASONS.items():
        assert reason in quarantine
        assert explanation in quarantine


def test_detection_rules_and_thresholds_are_documented(rendered):
    gold = catalog.section(rendered, "gold.sar_candidates")
    for rule_id in RULES:
        assert rule_id in gold
    # Thresholds are quoted from config, not retyped into prose.
    assert "min_txns" in gold and "dormancy_days" in gold


def test_nullability_documented_matches_what_silver_enforces(rendered):
    """The dictionary may only claim a rule the pipeline actually applies."""
    bronze = catalog.section(rendered, "bronze.transactions")
    for column in catalog.load_contract(CONTRACT):
        row = next(line for line in bronze.splitlines() if line.startswith(f"| `{column['name']}` |"))
        if not column["nullable"]:
            assert "required" in row and "unless" not in row
        elif "required_unless" in column:
            exemption = column["required_unless"]
            assert f"required unless `{exemption['column']}` = `{exemption['equals']}`" in row
        else:
            assert "optional" in row


def test_lineage_table_and_stages_are_documented(rendered):
    ops = catalog.section(rendered, "ops.lineage")
    for column, meaning in LINEAGE_COLUMNS.items():
        assert f"`{column}`" in ops
        assert meaning in ops
    for stage, description in STAGES.items():
        assert stage in ops and description in ops


def test_checked_in_dictionary_is_up_to_date(rendered):
    """The drift guard: regenerate with `make docs` when metadata changes."""
    published = (ROOT / "docs" / "data_dictionary.md").read_text()
    assert published == rendered, "docs/data_dictionary.md is stale — run `make docs` and commit the result"
