import hashlib
import json
from types import SimpleNamespace

import pytest

from pipeline.bronze import ingest_all, ingest_batch, load_contract
from pipeline.events import RunLog
from pipeline.silver import process_all, process_batch, resolve_salt

CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"
SALT = "test-salt"

# corruption_type (ground truth) -> failure reason the matching check emits
EXPECTED_REASON = {
    "null_fields": "required_null",
    "nonpositive_amount": "nonpositive_amount",
    "future_timestamp": "future_timestamp",
    "unknown_account": "unknown_account",
    "balance_break": "balance_break",
    "duplicate_txn": "duplicate_txn",
}


@pytest.fixture(scope="module")
def run(spark, generated, tmp_path_factory):
    raw_dir, result = generated
    root = tmp_path_factory.mktemp("lake")
    paths = SimpleNamespace(
        bronze=str(root / "bronze"),
        silver=str(root / "silver"),
        quarantine=str(root / "quarantine"),
        accounts=str(raw_dir / "accounts.csv"),
        events=root / "events.jsonl",
    )
    run_log = RunLog(paths.events)
    ingest_all(spark, str(raw_dir / "batches"), paths.bronze, CONTRACT, run_log=run_log)
    stats = process_all(
        spark,
        bronze_path=paths.bronze,
        silver_path=paths.silver,
        quarantine_path=paths.quarantine,
        accounts_csv=paths.accounts,
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
        run_log=run_log,
    )
    return SimpleNamespace(
        paths=paths,
        stats=stats,
        result=result,
        bronze=spark.read.format("delta").load(paths.bronze),
        silver=spark.read.format("delta").load(paths.silver),
        quarantine=spark.read.format("delta").load(paths.quarantine),
    )


def corrupted_ids(result):
    return {r.txn_id for r in result.corruptions}


def test_zero_loss_bronze_equals_silver_plus_quarantine(run):
    assert run.bronze.count() == run.silver.count() + run.quarantine.count()


def test_every_corrupted_row_is_quarantined_with_matching_reason(run):
    quarantined = {
        row["txn_id"]: row["failure_reason"]
        for row in run.quarantine.select("txn_id", "failure_reason").collect()
    }
    for record in run.result.corruptions:
        assert record.txn_id in quarantined, f"{record.corruption_type} row escaped quarantine"
    # Reason must match per corruption type. duplicate_txn is special: the kept
    # copy may be clean, but at least one quarantined copy carries the reason.
    quarantine_rows = run.quarantine.select("txn_id", "failure_reason").collect()
    reasons_by_id: dict[str, set] = {}
    for row in quarantine_rows:
        reasons_by_id.setdefault(row["txn_id"], set()).update(row["failure_reason"].split(";"))
    for record in run.result.corruptions:
        assert EXPECTED_REASON[record.corruption_type] in reasons_by_id[record.txn_id], (
            f"{record.corruption_type} on {record.txn_id} got {reasons_by_id[record.txn_id]}"
        )


def test_no_clean_row_is_quarantined(run):
    quarantined_ids = {row["txn_id"] for row in run.quarantine.select("txn_id").collect()}
    assert quarantined_ids <= corrupted_ids(run.result)


def test_scenario_rows_all_reach_silver(run):
    silver_ids = {row["txn_id"] for row in run.silver.select("txn_id").collect()}
    for label in run.result.labels:
        assert set(label.txn_ids) <= silver_ids, f"{label.scenario_id} lost rows before detection"


def test_silver_is_typed(run):
    types = {f.name: f.dataType.simpleString() for f in run.silver.schema.fields}
    assert types["event_ts"] == "timestamp"
    assert types["amount"] == "double"
    assert types["orig_balance_after"] == "double"


def test_pii_names_are_masked_and_dropped(run):
    assert "orig_name" not in run.silver.columns
    assert "dest_name" not in run.silver.columns
    assert "orig_name_hash" in run.silver.columns

    clean_named = run.result.transactions[
        ~run.result.transactions["txn_id"].isin(corrupted_ids(run.result))
        & run.result.transactions["orig_name"].notna()
    ].iloc[0]
    expected = hashlib.sha256((SALT + clean_named["orig_name"]).encode()).hexdigest()
    row = run.silver.where(f"txn_id = '{clean_named['txn_id']}'").collect()[0]
    assert row["orig_name_hash"] == expected


def test_null_names_hash_to_null(run):
    cash_in = run.silver.where("txn_type = 'CASH_IN'").limit(1).collect()
    assert cash_in and cash_in[0]["orig_name_hash"] is None


def test_quarantine_keeps_raw_evidence(run):
    # Quarantine preserves the raw strings exactly as Bronze holds them.
    types = {f.name: f.dataType.simpleString() for f in run.quarantine.schema.fields}
    assert types["amount"] == "string"
    assert types["event_ts"] == "string"
    assert "failure_reason" in run.quarantine.columns


def test_reprocessing_a_batch_is_idempotent(run, spark):
    batch_id = run.stats[0]["batch_id"]
    before = (run.silver.count(), run.quarantine.count())
    process_batch(
        spark,
        batch_id=batch_id,
        bronze_path=run.paths.bronze,
        silver_path=run.paths.silver,
        quarantine_path=run.paths.quarantine,
        accounts_csv=run.paths.accounts,
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
    )
    silver = spark.read.format("delta").load(run.paths.silver)
    quarantine = spark.read.format("delta").load(run.paths.quarantine)
    assert (silver.count(), quarantine.count()) == before


def test_stats_and_events_narrate_each_batch(run):
    assert all(s["rows_in"] == s["rows_silver"] + s["rows_quarantined"] for s in run.stats)
    events = [json.loads(line) for line in run.paths.events.read_text().splitlines()]
    by_type = {}
    for e in events:
        by_type.setdefault(e["event"], []).append(e)
    assert len(by_type["bronze_batch_ingested"]) == len(run.stats)
    assert len(by_type["silver_batch_processed"]) == len(run.stats)
    assert all("reasons" in e for e in by_type["silver_batch_processed"])


def test_uncastable_value_is_quarantined_as_cast_failure(spark, generated, tmp_path):
    raw_dir, result = generated
    acct_a, acct_b = result.accounts[0].account_id, result.accounts[1].account_id
    contract_names = [c["name"] for c in load_contract(CONTRACT)]
    row = {
        "txn_id": "TXN-castfail",
        "event_ts": "2026-01-01 10:00:00",
        "txn_type": "PAYMENT",
        "amount": "not-a-number",
        "orig_account": acct_a,
        "dest_account": acct_b,
        "orig_name": "A",
        "dest_name": "B",
        "orig_balance_before": "",
        "orig_balance_after": "",
        "dest_balance_before": "",
        "dest_balance_after": "",
        "channel": "mobile",
        "currency": "USD",
    }
    batch = tmp_path / "batch_2026-01-01.csv"
    batch.write_text(",".join(contract_names) + "\n" + ",".join(row[c] for c in contract_names) + "\n")

    bronze, silver, quarantine = str(tmp_path / "b"), str(tmp_path / "s"), str(tmp_path / "q")
    ingest_batch(spark, str(batch), bronze, CONTRACT)
    process_batch(
        spark,
        batch_id="2026-01-01",
        bronze_path=bronze,
        silver_path=silver,
        quarantine_path=quarantine,
        accounts_csv=str(raw_dir / "accounts.csv"),
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=SALT,
    )
    rows = spark.read.format("delta").load(quarantine).collect()
    assert len(rows) == 1
    assert "cast:amount" in rows[0]["failure_reason"]


def test_resolve_salt_requires_env(monkeypatch):
    monkeypatch.delenv("AML_MASKING_SALT", raising=False)
    with pytest.raises(RuntimeError, match="AML_MASKING_SALT"):
        resolve_salt()
    monkeypatch.setenv("AML_MASKING_SALT", "s3cret")
    assert resolve_salt() == "s3cret"
