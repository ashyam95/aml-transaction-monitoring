"""Evaluation harness: score the pipeline against the generator's answer key.

This is the ONLY pipeline component allowed to read ground_truth/ — the
sealed answer key the generator wrote and the pipeline never sees. It joins
detections against labels.csv and quarantine against corruptions.csv,
producing per-rule recall/precision and quarantine exactness.

Scale boundary, on purpose: this module collect()s quarantined rows to the
driver — proportional to data size, which is fine only because evaluation
runs exclusively in development, where an answer key exists at all. A
production-scale variant would compute the same metrics as distributed
joins and collect only the final numbers.

Precision is reported two ways: raw (flagged accounts that are this rule's
own targets), and scenario-aware (flagged accounts involved in ANY injected
scenario) — a layering intermediary flagged by the draining rule is a
cross-rule hit on a genuinely suspicious account, not a false positive in
the ordinary sense.
"""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
from pyspark.sql import SparkSession

# scenario_type in labels.csv -> the rule that must catch it
SCENARIO_RULE = {
    "structuring": "R1_structuring",
    "layering": "R2_layering",
    "velocity_burst": "R3_velocity",
    "draining": "R4_draining",
}

# corruption_type in corruptions.csv -> the quarantine reason that must appear
EXPECTED_REASON = {
    "null_fields": "required_null",
    "nonpositive_amount": "nonpositive_amount",
    "future_timestamp": "future_timestamp",
    "unknown_account": "unknown_account",
    "balance_break": "balance_break",
    "duplicate_txn": "duplicate_txn",
}


def _expected_accounts(label_row) -> list[str]:
    accounts = label_row.account_ids.split(";")
    # A draining label lists [target, recipient]; only the drained account
    # is expected to alert. Every other scenario expects all listed accounts.
    return accounts[:1] if label_row.scenario_type == "draining" else accounts


def evaluate(
    spark: SparkSession,
    sar_path: str,
    quarantine_path: str,
    ground_truth_dir: str,
    report_path: str,
    run_log=None,
) -> dict:
    truth = Path(ground_truth_dir)
    labels = pd.read_csv(truth / "labels.csv")
    corruptions = pd.read_csv(truth / "corruptions.csv")

    # Fail loud on an answer-key entry nothing scores, exactly as the
    # EXPECTED_REASON lookup below does for an unmapped corruption type. Silently
    # skipping it would report perfect coverage of a typology never measured.
    unmapped = sorted(set(labels["scenario_type"]) - set(SCENARIO_RULE))
    if unmapped:
        raise KeyError(f"labels.csv contains scenario types with no rule mapping: {unmapped}")

    sar = spark.read.format("delta").load(sar_path).select("rule_id", "account_id").collect()
    flagged_by_rule: dict[str, set] = {}
    for row in sar:
        flagged_by_rule.setdefault(row["rule_id"], set()).add(row["account_id"])

    all_scenario_accounts = {a for row in labels.itertuples() for a in row.account_ids.split(";")}

    detection = {}
    for scenario_type, rule_id in SCENARIO_RULE.items():
        expected = {
            a
            for row in labels.itertuples()
            if row.scenario_type == scenario_type
            for a in _expected_accounts(row)
        }
        flagged = flagged_by_rule.get(rule_id, set())
        caught = expected & flagged
        detection[rule_id] = {
            "expected": len(expected),
            "flagged": len(flagged),
            "caught": len(caught),
            "recall": round(len(caught) / len(expected), 4) if expected else None,
            "precision": round(len(caught) / len(flagged), 4) if flagged else None,
            "scenario_aware_precision": (
                round(len(flagged & all_scenario_accounts) / len(flagged), 4) if flagged else None
            ),
        }

    quarantine_rows = (
        spark.read.format("delta").load(quarantine_path).select("txn_id", "failure_reason").collect()
    )
    reasons_by_id: dict[str, set] = {}
    for row in quarantine_rows:
        reasons_by_id.setdefault(row["txn_id"], set()).update(row["failure_reason"].split(";"))

    corrupted_ids = set(corruptions["txn_id"])
    quarantined_ids = set(reasons_by_id)
    reason_match_rate = {}
    for corruption_type, group in corruptions.groupby("corruption_type"):
        expected_reason = EXPECTED_REASON[corruption_type]
        matched = sum(1 for tid in group["txn_id"] if expected_reason in reasons_by_id.get(tid, set()))
        reason_match_rate[corruption_type] = round(matched / len(group), 4)

    quarantine = {
        "corrupted": len(corrupted_ids),
        "quarantined": len(quarantined_ids),
        "recall": round(len(corrupted_ids & quarantined_ids) / len(corrupted_ids), 4)
        if corrupted_ids
        else None,
        "precision": round(len(quarantined_ids & corrupted_ids) / len(quarantined_ids), 4)
        if quarantined_ids
        else None,
        "reason_match_rate": reason_match_rate,
    }

    report = {"detection": detection, "quarantine": quarantine}
    out = Path(report_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2) + "\n")

    if run_log is not None:
        run_log.emit("evaluation_completed", **report)
    return report
