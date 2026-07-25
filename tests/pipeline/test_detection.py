import json
from types import SimpleNamespace

import pytest
import yaml

from datagen.config import load_config
from pipeline.detection import RULES, load_detection_config, run_detection
from pipeline.events import RunLog

DETECTION_CONFIG = "config/detection.yaml"
SAR_COLUMNS = {"rule_id", "account_id", "window_start", "window_end", "evidence", "detected_at"}


def scenario_accounts(result, scenario_type):
    return {
        account
        for label in result.labels
        if label.scenario_type == scenario_type
        for account in label.account_ids
    }


@pytest.fixture(scope="module")
def detection(spark, lake):
    stats = run_detection(
        spark,
        silver_path=lake.paths.silver,
        sar_path=lake.paths.sar,
        config_path=DETECTION_CONFIG,
        run_log=RunLog(lake.paths.events),
    )
    sar = spark.read.format("delta").load(lake.paths.sar)
    flagged = {
        rule: {r["account_id"] for r in sar.where(sar.rule_id == rule).select("account_id").collect()}
        for rule in RULES
    }
    return SimpleNamespace(stats=stats, sar=sar, flagged=flagged, result=lake.result, paths=lake.paths)


def test_thresholds_agree_between_datagen_and_detection():
    datagen_config = load_config("config/datagen.yaml")
    detection_config = load_detection_config(DETECTION_CONFIG)
    assert datagen_config.reporting_threshold == detection_config["reporting_threshold"]

    # The scenario knobs must stay inside what the rules can see.
    with open("config/datagen.yaml") as f:
        scenarios = yaml.safe_load(f)["scenarios"]
    rules = detection_config["rules"]
    assert scenarios["structuring"]["window_hours"] <= rules["structuring"]["window_hours"]
    s_lo, s_hi = scenarios["structuring"]["amount_band"]
    r_lo, r_hi = rules["structuring"]["band"]
    assert r_lo <= s_lo and s_hi <= r_hi
    f_lo, f_hi = scenarios["layering"]["forward_fraction"]
    d_lo, d_hi = rules["layering"]["forward_fraction"]
    assert d_lo <= f_lo and f_hi <= d_hi
    assert scenarios["layering"]["max_hop_delay_minutes"] <= rules["layering"]["max_gap_minutes"]


def test_all_four_rules_registered():
    assert set(RULES) == {"R1_structuring", "R2_layering", "R3_velocity", "R4_draining"}


def test_sar_schema(detection):
    assert set(detection.sar.columns) == SAR_COLUMNS
    row = detection.sar.limit(1).collect()[0]
    assert isinstance(json.loads(row["evidence"]), dict)


def test_r1_catches_injected_structuring(detection):
    assert scenario_accounts(detection.result, "structuring") <= detection.flagged["R1_structuring"]


def test_r2_catches_every_layering_chain_account(detection):
    assert scenario_accounts(detection.result, "layering") <= detection.flagged["R2_layering"]


def test_r3_catches_velocity_burst_target(detection):
    assert scenario_accounts(detection.result, "velocity_burst") <= detection.flagged["R3_velocity"]


def test_r3_does_not_flag_steady_merchants(detection):
    # Cold-start guard: a merchant doing its usual ~15 txns/day must not
    # alert just because the trailing window has little history yet. The
    # baseline is a true average over observed days, and accounts need
    # min_history_days of history before they are judged at all.
    merchants = {a.account_id for a in detection.result.accounts if a.persona == "small_merchant"}
    flagged_merchants = detection.flagged["R3_velocity"] & merchants
    assert flagged_merchants == set(), f"steady merchants flagged: {flagged_merchants}"


def test_r4_catches_drained_account(detection):
    drained = {label.account_ids[0] for label in detection.result.labels if label.scenario_type == "draining"}
    assert drained <= detection.flagged["R4_draining"]


def test_rerun_is_idempotent(spark, detection):
    before = detection.sar.count()
    run_detection(
        spark,
        silver_path=detection.paths.silver,
        sar_path=detection.paths.sar,
        config_path=DETECTION_CONFIG,
    )
    assert spark.read.format("delta").load(detection.paths.sar).count() == before


def test_detection_narrates_per_rule(detection):
    events = [json.loads(line) for line in detection.paths.events.read_text().splitlines()]
    rule_events = [e for e in events if e["event"] == "rule_evaluated"]
    assert {e["rule_id"] for e in rule_events} == set(RULES)
    assert all("candidates" in e for e in rule_events)


def test_stats_report_candidate_counts(detection):
    assert {s["rule_id"] for s in detection.stats} == set(RULES)
    for s in detection.stats:
        assert s["candidates"] >= 0
