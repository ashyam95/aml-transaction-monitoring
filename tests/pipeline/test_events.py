import json

from pipeline.events import RunLog


def test_events_append_as_json_lines(tmp_path):
    log = RunLog(tmp_path / "run" / "events.jsonl")
    log.emit("bronze_batch_ingested", batch_id="2026-01-01", rows_ingested=10)
    log.emit("silver_batch_processed", batch_id="2026-01-01", rows_silver=8, rows_quarantined=2)

    lines = (tmp_path / "run" / "events.jsonl").read_text().splitlines()
    events = [json.loads(line) for line in lines]
    assert [e["event"] for e in events] == ["bronze_batch_ingested", "silver_batch_processed"]
    assert events[0]["rows_ingested"] == 10
    assert events[1]["rows_quarantined"] == 2
    for e in events:
        assert "ts" in e
