"""Tests for canary_selfcheck feed, including schema drift tolerance."""
import json
from datetime import datetime, timezone

from pipelineagent.feeds.canary_selfcheck import parse


def test_parse_accepts_generated_w50():
    payload = json.loads("""{
        "generated_w50": "2026-12-23T03:26:07.152887+00:00",
        "summary": {
            "ok": 22,
            "breach": 0,
            "unknown": 0,
            "open_findings": 0
        }
    }""")
    rows, anomalies = parse(payload)
    assert len(rows) == 1
    r = rows[0]
    assert r["ok_cells"] == 22
    assert r["breach_cells"] == 0
    assert r["unknown_cells"] == 0
    assert r["open_findings"] == 0
    expected_ts = datetime.fromisoformat("2026-12-23T03:26:07.152887+00:00".replace("Z", "+00:00")).astimezone(timezone.utc)
    assert r["event_ts"] == expected_ts
    assert anomalies == ["schema drift: 'generated_at' key missing, using 'generated_w50' instead"]


def test_parse_still_works_with_generated_at():
    payload = json.loads("""{
        "generated_at": "2026-11-01T00:00:00Z",
        "summary": {
            "ok": 10,
            "breach": 2,
            "unknown": 1,
            "open_findings": 5
        }
    }""")
    rows, anomalies = parse(payload)
    assert len(rows) == 1
    r = rows[0]
    assert r["ok_cells"] == 10
    assert r["breach_cells"] == 2
    assert r["unknown_cells"] == 1
    assert r["open_findings"] == 5
    expected_ts = datetime.fromisoformat("2026-11-01T00:00:00Z".replace("Z", "+00:00")).astimezone(timezone.utc)
    assert r["event_ts"] == expected_ts
    assert anomalies == []
