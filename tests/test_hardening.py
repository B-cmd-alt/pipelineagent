"""Model fallback and cost, the per-feed repair budget, the agent-stage lease, the environment the gate
gives its own test run, and what the model and a person are shown."""
import json
import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path

from conftest import NOW

from pipelineagent import benchmark, harness, lease
from pipelineagent.agent import Agent, AgentContext
from pipelineagent.agent import MAX_PATCHES_PER_FEED_WEEK
from pipelineagent.agent import patch as patch_mod
from pipelineagent.agent.github import DryRunGitHub
from pipelineagent.detectors import Detection
from pipelineagent.ledger import apply, reconcile
from pipelineagent.schema import AGENT_STEPS, RUNS


def test_default_models_include_a_fallback(monkeypatch):
    monkeypatch.delenv("PIPELINEAGENT_MODEL", raising=False)
    assert patch_mod.models() == ["deepseek/deepseek-v4-pro", "z-ai/glm-5.3"]
    monkeypatch.setenv("PIPELINEAGENT_MODEL", "a/b")
    assert patch_mod.models() == ["a/b"]


def test_cost_is_summed_over_round_trips_and_recorded(monkeypatch, fleet):
    import json
    original = (patch_mod.Path(__file__).resolve().parent.parent / "pipelineagent" / "feeds" / "fred_dgs10.py").read_text()
    answers = [{"module_source": "not python (", "test_filename": "test_x.py", "test_source": "x = 1", "explanation": "bad"},
               {"module_source": original, "test_filename": "test_x.py", "test_source": "x = 1", "explanation": "good"}]
    sent = []

    class R:
        def __init__(self, d, cost):
            self.status_code, self._d, self.text = 200, {"model": "z-ai/glm-5.3", "usage": {"cost": cost},
                                                          "choices": [{"finish_reason": "stop", "message": {"content": json.dumps(d)}}]}, "x"

        def json(self):
            return self._d

    def post(url, json=None, headers=None, timeout=None):
        sent.append(json)
        return R(answers[len(sent) - 1], 0.0123 if len(sent) == 1 else 0.004)

    monkeypatch.setattr(patch_mod.requests, "post", post)
    monkeypatch.setenv("OPENROUTER_API_KEY", "k")
    p = patch_mod.propose(fleet.feed("fred_dgs10"), original, "schema", "DATE,DGS10")
    assert p.explanation == "good" and p.model == "z-ai/glm-5.3" and abs(p.cost_usd - 0.0163) < 1e-9
    assert sent[0]["usage"] == {"include": True} and sent[0]["models"] == ["deepseek/deepseek-v4-pro", "z-ai/glm-5.3"]


def test_benchmark_sums_recorded_patch_cost(wh):
    harness.record(wh, {"fred_dgs10": harness.Injection("fred_dgs10", "schema_rename")}, "r", NOW)
    d = reconcile([Detection("fred_dgs10", "write_recency", "BREACH", 81.0, 80.0, "s")], [], {}, "r1", NOW + timedelta(hours=3))
    apply(d, wh)
    fid = d.opened[0]["finding_id"]
    wh.append("agent_steps", [{"finding_id": fid, "ts": NOW + timedelta(hours=3, minutes=i), "run_id": "r", "attempt": i + 1, "step": "patch", "outcome": "ok",
                               "detail": f"x [model m, cost ${c}]", "ref": None} for i, c in enumerate(("0.0100", "0.0025"))], AGENT_STEPS)
    res = benchmark.run(wh, now=NOW + timedelta(days=5))
    assert res["episodes"][0].model_cost_usd == 0.0125 and res["totals"]["model_cost_usd"] == 0.0125


def test_a_feed_over_its_weekly_repair_budget_escalates_without_calling_the_model(fleet, wh, tmp_path):
    calls = []
    earlier = reconcile([Detection("fred_dgs10", "head_lag", "BREACH", 121.0, 120.0, "s")], [], {}, "r0", NOW - timedelta(days=2))
    apply(earlier, wh)  # an earlier finding on the same feed used up the week's budget
    d = reconcile([Detection("fred_dgs10", "write_recency", "BREACH", 81.0, 80.0, "s")], wh.open_findings(), wh.latest_dispositions(), "r1", NOW)
    apply(d, wh)
    old = d.opened[0]["finding_id"]
    wh.append("agent_steps", [{"finding_id": earlier.opened[0]["finding_id"], "ts": NOW - timedelta(days=1), "run_id": "r", "attempt": 1, "step": "patch", "outcome": "ok", "detail": "x", "ref": None}
                              for _ in range(MAX_PATCHES_PER_FEED_WEEK)], AGENT_STEPS)
    wh.append("_runs", [{"run_id": "r", "feed": "fred_dgs10", "started_at": NOW, "finished_at": NOW, "status": "failed", "reason": "exception:ValueError",
                         "rows_written": 0, "duration_s": 1.0, "http_status": 200, "requests_used": 1, "source_modified": None,
                         "content_sha256": "sha-bad", "error": "schema: expected columns observation_date,DGS10; got ['DATE', 'DGS10']", "code_sha256": "c"}], RUNS)
    ctx = AgentContext(fleet=fleet, package_root=tmp_path, github=DryRunGitHub(tmp_path / "site"), payload_loader=lambda f, s: b"DATE,DGS10\n",
                       deployer=lambda s: None, proposer=lambda **k: calls.append(1))
    Agent(wh, ctx, "r2", NOW).run([d.opened[0]], [], {})
    assert calls == [] and wh.latest_dispositions()[old]["disposition"] == "ESCALATED"
    assert "repair budget" in wh.latest_dispositions()[old]["note"]


def test_lease_admits_one_holder_and_takes_over_a_stale_one(tmp_path, monkeypatch):
    monkeypatch.delenv("PIPELINEAGENT_PAYLOAD_BUCKET", raising=False)
    monkeypatch.delenv("PIPELINEAGENT_SITE_BUCKET", raising=False)
    monkeypatch.setenv("PIPELINEAGENT_PAYLOAD_DIR", str(tmp_path))
    now = datetime(2026, 11, 11, 3, tzinfo=timezone.utc)
    with lease.agent_stage("a", now) as a:
        with lease.agent_stage("b", now + timedelta(minutes=5)) as b:
            assert a is True and b is False
        with lease.agent_stage("c", now + lease.STALE + timedelta(minutes=1)) as c:
            assert c is True  # a's lease is older than STALE: a crashed run's, taken over
    with lease.agent_stage("d", now + timedelta(hours=3)) as d:
        assert d is True  # released on exit


def test_the_gates_own_test_run_sees_none_of_the_jobs_settings(monkeypatch, tmp_path):
    """The gate re-runs the suite inside the deployed job. Handed the job's environment, that suite asks for
    the lease its caller holds and writes test payloads to the job's bucket, so no patch can pass
    (ops/DRILL.md, 2026-12-02). It is given the environment minus everything that points at something live."""
    from pipelineagent.agent import gate
    seen = {}

    class Done:
        returncode, stdout, stderr = 0, "1 passed", ""

    def run(cmd, **kw):
        seen.update(kw)
        return Done()

    live = ("PIPELINEAGENT_SITE_BUCKET", "PIPELINEAGENT_PAYLOAD_BUCKET", "PIPELINEAGENT_WAREHOUSE", "PIPELINEAGENT_FLEET",
            "GITHUB_TOKEN", "GITHUB_REPO", "OPENROUTER_API_KEY", "FRED_API_KEY", "GIT_COMMIT")
    for name in live:
        monkeypatch.setenv(name, "set-on-the-job")
    monkeypatch.setattr(gate.subprocess, "run", run)
    (tmp_path / "tests").mkdir()
    assert gate.run_tests(tmp_path)[0] is True
    env = seen.get("env")
    assert env is not None, "the gate's test run inherits the whole environment of the job"
    assert [name for name in live if name in env] == []
    assert env.get("PATH") == os.environ.get("PATH")  # everything else is passed on unchanged


def test_every_setting_the_package_reads_is_kept_out_of_the_gates_test_run():
    """A setting added later and forgotten would bring the same failure back, so the list is checked against
    the code: every environment variable the package reads is a PIPELINEAGENT_ one (dropped by prefix), or is
    named in gate.LIVE_ENV, or is named here as harmless."""
    from pipelineagent.agent import gate
    harmless = {"LOG_LEVEL"}
    read = set()
    for path in (Path(__file__).resolve().parent.parent / "pipelineagent").rglob("*.py"):
        read |= set(re.findall(r"""os\.environ(?:\.get|\.pop|\.setdefault)?\s*[(\[]\s*["']([A-Z][A-Z0-9_]*)["']""", path.read_text()))
    assert {"GITHUB_TOKEN", "PIPELINEAGENT_SITE_BUCKET", "LOG_LEVEL"} <= read  # the scan still finds what it is for
    loose = sorted(n for n in read if not n.startswith("PIPELINEAGENT_") and n not in gate.LIVE_ENV and n not in harmless)
    assert loose == [], f"read by the package but passed on to the gate's test run: {loose}"


def test_a_long_payload_is_shown_as_its_two_ends_with_the_gap_stated():
    """What the patch model is shown must not be a silent prefix. On 2026-12-02 the canary's page was 147,518
    bytes, the model saw 4,000, the `summary` block was the last key, and two of three patches rewrote what
    was not broken (ops/DRILL.md)."""
    from pipelineagent.agent import payload_view
    page = json.dumps({"generated_w49": "2026-12-02T05:24:00+00:00", "ledger": [{"n": i, "detail": "x" * 60} for i in range(1700)],
                       "summary": {"ok": 15, "breach": 3, "unknown": 2, "open_findings": 5}}).encode()
    assert len(page) > 140_000
    view = payload_view(page)
    assert '"generated_w49"' in view and '"summary": {"ok": 15' in view  # both ends of the page
    assert f"{len(page) - 4000:,} of {len(page):,} bytes not shown" in view  # and how much lies between them
    assert len(view) < 4200
    small = b'{"generated_at": "2026-12-02T05:24:00+00:00", "summary": {"ok": 15}}'
    assert payload_view(small) == small.decode()  # a payload that fits is shown whole, with no marker


def test_the_issue_a_person_reads_keeps_each_step_whole():
    """An issue kept 200 characters of each step. For a gate rejection the cut fell before the name of the
    failing test (2026-12-02 drill). A step is stored at under 500 characters; a person is shown all of it."""
    from pipelineagent.agent import _issue_body
    detail = ("REPLAY_PASSED,TESTS_FAILED: failing payload 0: base schema: expected key 'generated_at'; got ['benchmark', 'disposition_counts', "
              "'drills', 'errors', 'generated_w49', 'grid', 'heartbeat', 'heartbeat_max_age_hours', 'last_24h', 'ledger', 'open_findings', "
              "'open_findings_unavailable'] -> patched 1 rows; tests: FAILED tests/test_drills.py::test_canary_parses_the_published_page_and_fails_loudly_without_a_clock")
    assert 200 < len(detail) <= 428  # as stored: the reason codes plus 400 characters of the gate's diagnosis
    body = _issue_body("f1", [{"attempt": 3, "step": "gate", "outcome": "failed", "detail": detail, "ref": None}])
    assert "test_canary_parses_the_published_page_and_fails_loudly_without_a_clock" in body
