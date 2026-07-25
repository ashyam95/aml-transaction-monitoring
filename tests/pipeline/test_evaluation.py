import json
from types import SimpleNamespace

import pytest

from pipeline.evaluation import evaluate


@pytest.fixture(scope="module")
def report(spark, lake, detected, tmp_path_factory):
    out = tmp_path_factory.mktemp("eval") / "evaluation_report.json"
    result = evaluate(
        spark,
        sar_path=lake.paths.sar,
        quarantine_path=lake.paths.quarantine,
        ground_truth_dir=str(lake.raw_dir / "ground_truth"),
        report_path=str(out),
        run_log=None,
    )
    return SimpleNamespace(metrics=result, path=out, lake=lake)


def test_quarantine_is_perfect(report):
    q = report.metrics["quarantine"]
    assert q["recall"] == 1.0, "a ground-truth-corrupted row escaped quarantine"
    assert q["precision"] == 1.0, "a clean row was quarantined"


def test_every_corruption_type_matched_its_check(report):
    for corruption_type, rate in report.metrics["quarantine"]["reason_match_rate"].items():
        assert rate == 1.0, f"{corruption_type} rows not quarantined under the matching check"


def test_detection_floor_every_rule(report):
    # In the seeded fixture every injected scenario is catchable, so the
    # floor is total recall. Real-world tuning would relax this per rule.
    for rule_id, metrics in report.metrics["detection"].items():
        assert metrics["recall"] == 1.0, f"{rule_id} missed injected accounts: {metrics}"


def test_precision_reported_both_ways(report):
    for rule_id, metrics in report.metrics["detection"].items():
        assert 0 < metrics["precision"] <= 1.0
        assert metrics["scenario_aware_precision"] >= metrics["precision"]


def test_report_written_as_json(report):
    on_disk = json.loads(report.path.read_text())
    assert on_disk == report.metrics


def test_evaluation_narrates(spark, lake, detected, tmp_path):
    from pipeline.events import RunLog

    events_path = tmp_path / "events.jsonl"
    evaluate(
        spark,
        sar_path=lake.paths.sar,
        quarantine_path=lake.paths.quarantine,
        ground_truth_dir=str(lake.raw_dir / "ground_truth"),
        report_path=str(tmp_path / "report.json"),
        run_log=RunLog(events_path),
    )
    events = [json.loads(line) for line in events_path.read_text().splitlines()]
    assert events[-1]["event"] == "evaluation_completed"
    assert "detection" in events[-1] and "quarantine" in events[-1]
