"""The streaming progress log: one JSON line per event, the fields health.py reads."""

import json
from types import SimpleNamespace

from spark import progress


def fake_progress(**kw):
    values = {
        "name": "gold",
        "batchId": 4,
        "timestamp": "2026-12-01T10:00:00Z",
        "numInputRows": 120,
        "inputRowsPerSecond": 2.0,
        "processedRowsPerSecond": 40.0,
        "batchDuration": 3000,
        "stateOperators": [SimpleNamespace(numRowsDroppedByWatermark=2),
                           SimpleNamespace(numRowsDroppedByWatermark=None)],
        "sources": [SimpleNamespace(endOffset='{"transactions": {"0": 12, "1": 9}}')],
    }
    values.update(kw)
    return SimpleNamespace(**values)


def test_offsets_are_flattened_by_partition():
    assert progress._offsets('{"t": {"0": 5, "1": 7}}') == {"0": 5, "1": 7}
    assert progress._offsets(None) == {}
    assert progress._offsets("[]") == {}


def test_a_progress_record_sums_late_rows_and_keeps_offsets():
    record = progress.progress_record(fake_progress())
    assert record["late_rows_dropped"] == 2
    assert record["end_offsets"] == {"0": 12, "1": 9}
    assert record["input_rows"] == 120 and record["event"] == "progress"


def test_the_listener_writes_every_event_in_order(tmp_path):
    log = progress.ProgressLog(tmp_path / "logs" / "progress.jsonl")
    log.onQueryStarted(SimpleNamespace(id="q1", name="gold", timestamp="t0"))
    log.onQueryProgress(SimpleNamespace(progress=fake_progress()))
    log.onQueryIdle(SimpleNamespace(id="q1", timestamp="t1"))
    log.onQueryStarted(SimpleNamespace(id="q2", name=None, timestamp="t2"))
    log.onQueryTerminated(SimpleNamespace(id="q2", exception="boom"))
    text = (tmp_path / "logs" / "progress.jsonl").read_text()
    lines = [json.loads(line) for line in text.splitlines()]
    events = [line["event"] for line in lines]
    assert events == ["started", "progress", "idle", "started", "terminated"]
    assert lines[2]["query"] == "gold"  # idle events carry the name the query started with
    assert lines[4]["query"] == "q2" and lines[4]["exception"] == "boom"  # unnamed: by id
