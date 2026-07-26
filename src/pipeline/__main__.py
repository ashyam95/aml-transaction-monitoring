"""CLI entry point: python -m pipeline [raw_dir] [lake_dir]

Runs Bronze ingest over every batch in raw_dir, then Silver over every
Bronze batch. Writes Delta tables plus the run event log under lake_dir.

The whole invocation shares one run_id: it tags every event in the log and
is stamped into every Delta commit the run makes (see pipeline/lineage.py).
"""

import sys
from pathlib import Path

from pipeline.bronze import ingest_all
from pipeline.detection import run_detection
from pipeline.dimensions import publish_accounts
from pipeline.evaluation import evaluate
from pipeline.events import RunLog
from pipeline.lineage import LINEAGE_PATH, build_lineage, tables_in
from pipeline.reconciliation import reconcile
from pipeline.session import build_spark
from pipeline.silver import process_all, resolve_salt

CONTRACT = "config/schemas/bronze_transactions.json"
REGISTRY = "config/pii_registry.yaml"
DETECTION = "config/detection.yaml"


def main() -> None:
    raw_dir = Path(sys.argv[1] if len(sys.argv) > 1 else "data/raw")
    lake_dir = Path(sys.argv[2] if len(sys.argv) > 2 else "data/lake")
    salt = resolve_salt()

    spark = build_spark(app_name="aml-pipeline")
    run_log = RunLog(lake_dir / "events.jsonl")

    bronze_stats = ingest_all(
        spark, str(raw_dir / "batches"), str(lake_dir / "bronze" / "transactions"), CONTRACT, run_log=run_log
    )
    silver_stats = process_all(
        spark,
        bronze_path=str(lake_dir / "bronze" / "transactions"),
        silver_path=str(lake_dir / "silver" / "transactions"),
        quarantine_path=str(lake_dir / "silver" / "quarantine"),
        accounts_csv=str(raw_dir / "accounts.csv"),
        contract_path=CONTRACT,
        registry_path=REGISTRY,
        salt=salt,
        run_log=run_log,
    )
    dimension_stats = publish_accounts(
        spark,
        accounts_csv=str(raw_dir / "accounts.csv"),
        out_path=str(lake_dir / "silver" / "accounts"),
        registry_path=REGISTRY,
        salt=salt,
        run_log=run_log,
    )
    detection_stats = run_detection(
        spark,
        silver_path=str(lake_dir / "silver" / "transactions"),
        sar_path=str(lake_dir / "gold" / "sar_candidates"),
        config_path=DETECTION,
        run_log=run_log,
    )
    recon_rows = reconcile(
        spark,
        bronze_path=str(lake_dir / "bronze" / "transactions"),
        silver_path=str(lake_dir / "silver" / "transactions"),
        quarantine_path=str(lake_dir / "silver" / "quarantine"),
        report_path=str(lake_dir / "gold" / "reconciliation"),
        run_log=run_log,
    )
    ground_truth = raw_dir / "ground_truth"
    evaluation = None
    if ground_truth.exists():  # real deployments have no answer key
        evaluation = evaluate(
            spark,
            sar_path=str(lake_dir / "gold" / "sar_candidates"),
            quarantine_path=str(lake_dir / "silver" / "quarantine"),
            ground_truth_dir=str(ground_truth),
            report_path=str(lake_dir / "gold" / "evaluation_report.json"),
            run_log=run_log,
        )
    # Last: lineage reads the commits every stage above just made.
    lineage_rows = build_lineage(
        spark, tables_in(lake_dir), str(lake_dir / LINEAGE_PATH), run_log=run_log
    ).count()
    spark.stop()

    rows_in = sum(s["rows_ingested"] for s in bronze_stats)
    silver_rows = sum(s["rows_silver"] for s in silver_stats)
    quarantined = sum(s["rows_quarantined"] for s in silver_stats)
    reasons: dict[str, int] = {}
    for s in silver_stats:
        for reason, count in s["reasons"].items():
            reasons[reason] = reasons.get(reason, 0) + count
    sar = {s["rule_id"]: s["candidates"] for s in detection_stats}
    print(
        f"Bronze: {rows_in} rows across {len(bronze_stats)} batches | "
        f"Silver: {silver_rows} | Quarantine: {quarantined} {reasons} | "
        f"zero-loss: {rows_in == silver_rows + quarantined} | SAR candidates: {sar}"
    )
    recon_ok = all(r["rows_ok"] and r["amounts_ok"] for r in recon_rows)
    print(f"Reconciliation: {len(recon_rows)} batches, all tie out: {recon_ok}")
    print(
        f"Dimensions: silver.accounts {dimension_stats['rows']} rows, "
        f"masked {dimension_stats['masked_columns']}"
    )
    print(f"Lineage: run_id={run_log.run_id} | {lineage_rows} commits recorded in {LINEAGE_PATH}")
    if evaluation:
        rules = {
            rule: f"recall={m['recall']} precision={m['precision']} (scenario-aware {m['scenario_aware_precision']})"
            for rule, m in evaluation["detection"].items()
        }
        q = evaluation["quarantine"]
        print(f"Evaluation vs ground truth: quarantine recall={q['recall']} precision={q['precision']}")
        for rule, line in rules.items():
            print(f"  {rule}: {line}")


if __name__ == "__main__":
    main()
