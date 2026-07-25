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
    for metrics in report.metrics["detection"].values():
        assert 0 < metrics["precision"] <= 1.0
        assert metrics["scenario_aware_precision"] >= metrics["precision"]


def test_every_generator_scenario_maps_to_a_rule():
    """A scenario the generator can inject must be something evaluation scores.

    Without this, adding a typology to datagen silently produces labels nothing
    is ever measured against — the answer key would grow a section no exam
    covers. The mirror of the KeyError EXPECTED_REASON already raises for an
    unmapped corruption type.
    """
    from datagen.scenarios import SCENARIOS
    from pipeline.evaluation import SCENARIO_RULE

    assert set(SCENARIOS.names()) == set(SCENARIO_RULE)


def test_unmapped_scenario_in_labels_fails_loudly(spark, lake, detected, tmp_path):
    """Defence in depth: labels from an older/newer generator must not be ignored."""
    truth = tmp_path / "ground_truth"
    truth.mkdir()
    (truth / "labels.csv").write_text(
        "scenario_id,scenario_type,account_ids,txn_ids,params_json\nsmurf-0,smurfing,ACC000001,TXN-1,{}\n"
    )
    (lake.raw_dir / "ground_truth" / "corruptions.csv").read_text()  # sanity: real one exists
    (truth / "corruptions.csv").write_text("txn_id,corruption_type,field\n")

    with pytest.raises(KeyError, match="smurfing"):
        evaluate(
            spark,
            sar_path=lake.paths.sar,
            quarantine_path=lake.paths.quarantine,
            ground_truth_dir=str(truth),
            report_path=str(tmp_path / "report.json"),
        )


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
