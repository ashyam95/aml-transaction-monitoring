"""An alert's window must describe the pattern that fired, not the account's whole history.

These drive the rules directly with small hand-built frames rather than the
shared lake, because the property under test is about *which rows group into
one alert* — easiest to state when you control the timeline exactly.
"""

from datetime import datetime, timedelta

import pytest
from pyspark.sql.types import DoubleType, StringType, StructField, StructType, TimestampType

from pipeline.detection import load_detection_config, rule_structuring, rule_velocity

CONFIG = load_detection_config("config/detection.yaml")
THRESHOLD = float(CONFIG["reporting_threshold"])

# Explicit, because a column that is null on every row cannot be inferred —
# and cash transactions legitimately have one side missing.
SILVER_SCHEMA = StructType(
    [
        StructField("txn_id", StringType()),
        StructField("event_ts", TimestampType()),
        StructField("txn_type", StringType()),
        StructField("amount", DoubleType()),
        StructField("orig_account", StringType()),
        StructField("dest_account", StringType()),
    ]
)


def _deposits(account: str, start: datetime, count: int, minutes_apart: int = 30) -> list[tuple]:
    """`count` near-threshold cash deposits, tight enough to trip structuring."""
    return [
        (
            f"TXN-{account}-{start:%Y%m%d%H%M}-{i}",
            start + timedelta(minutes=minutes_apart * i),
            "CASH_IN",
            0.9 * THRESHOLD,
            None,
            account,
        )
        for i in range(count)
    ]


def _silver(spark, rows: list[tuple]):
    return spark.createDataFrame(rows, SILVER_SCHEMA)


@pytest.fixture(scope="module")
def structuring_params():
    return CONFIG["rules"]["structuring"]


def test_single_burst_produces_exactly_one_alert(spark, structuring_params):
    rows = _deposits("ACC-A", datetime(2026, 1, 5, 9, 0), count=4)
    alerts = rule_structuring(_silver(spark, rows), structuring_params, THRESHOLD).collect()

    assert len(alerts) == 1
    assert alerts[0]["account_id"] == "ACC-A"


def test_bursts_weeks_apart_are_separate_alerts(spark, structuring_params):
    """Two episodes on one account are two alerts, not one spanning the gap."""
    rows = _deposits("ACC-A", datetime(2026, 1, 5, 9, 0), count=4)
    rows += _deposits("ACC-A", datetime(2026, 1, 26, 9, 0), count=4)

    alerts = sorted(
        rule_structuring(_silver(spark, rows), structuring_params, THRESHOLD).collect(),
        key=lambda row: row["window_start"],
    )

    assert len(alerts) == 2, "matches three weeks apart collapsed into one alert"
    assert alerts[0]["window_end"] < alerts[1]["window_start"]
    assert alerts[0]["window_start"].day == 5
    assert alerts[1]["window_start"].day == 26


def test_alert_window_never_exceeds_the_rule_window(spark, structuring_params):
    """The invariant: R1 looks at `window_hours`, so an R1 alert cannot span more."""
    rows = _deposits("ACC-A", datetime(2026, 1, 5, 9, 0), count=4)
    rows += _deposits("ACC-A", datetime(2026, 1, 26, 9, 0), count=4)
    rows += _deposits("ACC-B", datetime(2026, 1, 10, 9, 0), count=5)

    alerts = rule_structuring(_silver(spark, rows), structuring_params, THRESHOLD).collect()

    limit = timedelta(hours=structuring_params["window_hours"])
    for alert in alerts:
        span = alert["window_end"] - alert["window_start"]
        assert span <= limit, f"alert spans {span}, wider than the rule's {limit} window"


def test_separate_accounts_never_share_an_alert(spark, structuring_params):
    rows = _deposits("ACC-A", datetime(2026, 1, 5, 9, 0), count=4)
    rows += _deposits("ACC-B", datetime(2026, 1, 5, 9, 0), count=4)

    alerts = rule_structuring(_silver(spark, rows), structuring_params, THRESHOLD).collect()
    assert {alert["account_id"] for alert in alerts} == {"ACC-A", "ACC-B"}
    assert len(alerts) == 2


def _daily_activity(account: str, day: datetime, count: int) -> list[tuple]:
    return [
        (f"TXN-{account}-{day:%Y%m%d}-{i}", day + timedelta(minutes=i), "PAYMENT", 100.0, account, None)
        for i in range(count)
    ]


def test_velocity_consecutive_spike_days_are_one_alert(spark):
    """A two-day spike is one episode; a later spike is a second alert."""
    params = CONFIG["rules"]["velocity"]
    rows = []
    # Quiet baseline so the spikes stand out, and enough history to be judged.
    for offset in range(10):
        rows += _daily_activity("ACC-A", datetime(2026, 1, 1) + timedelta(days=offset), count=1)
    rows += _daily_activity("ACC-A", datetime(2026, 1, 11), count=params["min_daily"] + 5)
    rows += _daily_activity("ACC-A", datetime(2026, 1, 12), count=params["min_daily"] + 5)
    rows += _daily_activity("ACC-A", datetime(2026, 1, 25), count=params["min_daily"] + 5)

    alerts = sorted(
        rule_velocity(_silver(spark, rows), params, THRESHOLD).collect(),
        key=lambda row: row["window_start"],
    )

    assert len(alerts) == 2, f"expected the two-day spike to merge and the later one to split: {alerts}"
    assert alerts[0]["window_start"].day == 11 and alerts[0]["window_end"].day == 12
    assert alerts[1]["window_start"].day == 25
