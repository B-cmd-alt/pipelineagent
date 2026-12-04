# Live drill: prove the automatic repair loop end to end

A controlled failure, injected on the deployed job, that must travel the whole path:
archived bytes → detector → finding → agent triage → replay → model patch → PR → gate →
auto-merge → Cloud Build deploy → verification → `FIXED`. Nothing is simulated; the only
unreal thing is the cause.

## Class 2 (schema drift) on CoinGecko

```bash
# 1. arm: the harness renames the `usd` key in every CoinGecko payload the parser sees
gcloud run jobs update pipelineagent-run --project=<PROJECT> --region=<REGION> \
  --update-env-vars=PIPELINEAGENT_INJECT=coingecko_prices=schema_rename
```

What should happen, hour by hour (the job runs at :23):

| when | what | where to look |
|---|---|---|
| run 1 | fetch fails with `schema: expected key 'usd'`; the injected bytes are archived; `harness_injections` gets its first row (ground truth, MTTD clock starts) | `_runs` (status failed), bucket `raw/coingecko_prices/<sha>` |
| ~3h later | `write_recency` passes its 3h SLA → finding OPENED | `findings`, dashboard card |
| same run | agent: triage `schema_drift → patch`, replay reproduces the breach on the archived bytes, model proposes a parser that accepts `usd` and `usd_price`, replay clears, gate `PASS`, PR opened, **merged**, Cloud Build triggered | `agent_steps`, the PR on GitHub |
| next 1–2 runs | job runs the new image (`GIT_COMMIT` = merge sha), rows land again, finding CLOSES → disposition `FIXED` with the PR's `verdict.json` as evidence | dashboard chain: all green through `verify` |

```bash
# 2. disarm when FIXED is recorded (or after the drill window), then watch one more run stay green
gcloud run jobs update pipelineagent-run --project=<PROJECT> --region=<REGION> --remove-env-vars=PIPELINEAGENT_INJECT
```

The patched parser keeps accepting the real `usd` key (the gate's healthy-payload check
guarantees identical rows on unmodified payloads), so disarming is safe.

**Two injections at once** need gcloud's custom delimiter, because `--update-env-vars` splits on
commas: `--update-env-vars='^;^PIPELINEAGENT_INJECT=github_status=stale_source,ieso_ontario_demand=frozen_payload'`.
Without it the second pair becomes a stray env var and the second drill never arms (seen 2026-11-09).

## Class 3 (stale source) on any feed — the "correct refusal" drill

`PIPELINEAGENT_INJECT=<feed>=stale_source` makes every fetch time out. Expected: finding after the
SLA, triage `stale_source → defer` once, then `escalate`: one GitHub issue, disposition
`ESCALATED`, **no PR**. Disarm; the finding closes as the source "recovers"; the ESCALATED
disposition stays as the record (a human may dispose it BENIGN with a note).

## Class 1 (green job, dead data) on a daily feed

`PIPELINEAGENT_INJECT=ieso_ontario_demand=frozen_payload` makes every fetch return the last archived
healthy bytes with HTTP 200. The job exits 0 every hour; the feed records `no_change` (same
content hash), so no rows land. Expected: `write_recency` OPENED after the 48h SLA (30h until 2026-12-04; daily feeds
carry long SLAs by design, so this drill takes more than a day), triage
`green_job_dead_data → escalate` (nothing in the repo can make a frozen publisher move), one issue,
`ESCALATED`, **no PR**. Disarm; the next run lands the real file, the finding closes and the agent
closes its own issue. On an hourly append-every-poll feed the same injection surfaces as
`head_lag` instead (rows land, the data's own clock stands still) — also an escalation, labelled
`stale_source` by triage.

## Record — class 3 drill on github_status, 2026-11-09

Armed 03:11Z (`stale_source`: every fetch times out). Timeline (UTC): first injected failure
03:24 → `write_recency` OPENED 06:25 (MTTD 3h01m; the 3h SLA is the floor) → agent triage
`stale_source → defer` 06:25 ("waiting one run before escalating") → 07:25 `escalate`: exactly one
issue (#19), disposition ESCALATED, **no PR, no model call** → disarmed 07:38, next run landed a row,
finding CLOSED 07:40 → the agent closed #19 itself in the same run (`issue_closed`, PR #14 behaviour).
Benchmark verdict CORRECT (expected ESCALATED), MTTR 60 min. The ESCALATED disposition stays as the
record of what the agent decided; the issue list is back to what still needs a person. Zero defects
found this time — the loop behaved exactly as DESIGN §4 row 3 says.

## Record — class 1 drill on ieso_ontario_demand, 2026-11-09/10

Armed 03:28Z on the 9th (`frozen_payload`). Every hourly run ended `no_change` with exit 0 for 27
hours. `write_recency` OPENED 06:26Z on the 10th, exactly 30.0h after the last real write; the same
run triaged `green_job_dead_data → escalate`: one issue (#22), ESCALATED, **no PR, no model call**.
Benchmark verdict CORRECT. MTTD is 1616 min from injection, which is the 30h SLA of a daily feed, not
slowness: for this class detection time is whatever the SLA is.

Two things the drill exposed:
- The agent's disposition and the ledger's auto "awaiting triage" row carried the same timestamp, so
  "latest row wins" was a tie and the finding was triaged a second time an hour later (no second
  issue, but a wrong MTTR). Agent rows are now written strictly after the run's ledger rows.
- After disarming, the feed was `skipped: refreshed 0.6h ago`: the injected `no_change` runs had
  reset the daily due-clock, so recovery waits for the next due fetch (~20h). A harness artefact; a
  real frozen publisher has the same shape, and the finding simply stays ESCALATED until data moves.

## Scheduled drills (layer 2)

`fleet.yaml` has a `drills:` block: `canary_selfcheck` is broken every Wednesday 02:00–10:00 UTC, the
kind rotating by week number (`harness.scheduled`). Nobody arms or disarms it; the window closing is
the recovery, and the agent closes its own issue. A schema-drift week ends with a real merged PR that
teaches the canary parser that week's key. `PIPELINEAGENT_INJECT` still works for manual drills and
overrides the schedule for the feeds it names. `drillwatch` raises an issue on a WRONG or MISSED
verdict, or after eight days without a drill. The revert path has its own kind, `moving_target`, run by hand rather than weekly because each run
adds three merges and three reverts to `main`: the renamed key changes every hour, so every patch
passes the gate on the archived bytes and then fails live. Expected: merge → still open after 2 runs →
automatic revert and redeploy, three times → ESCALATED with one issue. The benchmark scores the kind
as expecting ESCALATED and counts the reverts.

A failed drill stays red on the dashboard until a person settles its alarm, with the cause and the
fixing PR. The alarm id is in the watchdog's issue and in `data.json` (`drills[].alarms[].id`):

```bash
python -m pipelineagent dispose drill:canary_selfcheck:2026111102 FIXED --who <you> \
  --note "<what was wrong and what fixed it>" --evidence-ref <PR url>
```

The episode keeps its WRONG verdict in the benchmark; the page then shows the explanation beside it.

## Reading the result

```sql
-- MTTD per injection: first OPENED after the first ground-truth row
SELECT i.feed, MIN(i.ts) injected_at, MIN(f.event_at) detected_at,
       TIMESTAMP_DIFF(MIN(f.event_at), MIN(i.ts), MINUTE) mttd_min
FROM pipelineagent.harness_injections i
JOIN pipelineagent.findings f ON f.feed = i.feed AND f.event = 'OPENED' AND f.event_at >= i.ts
GROUP BY i.feed;
```

Rules the drill does not relax: the agent never widens an SLA or disables a detector to make the
finding go away; the gate rejects that, injection or not.

## Record — class 2 drill, 2026-11-08/09

The first live drill found four defects, every one of them in the repo's own tests or gate,
none in the model's patches. Each was fixed and the finding re-queued:

| attempt | gate verdict | real cause | fix |
|---|---|---|---|
| 1 | `TESTS_FAILED` | a harness test asserted the parser *rejects* `usd_price` | test asserts the injected bytes, not the parser's reaction (#4) |
| 2 | `TESTS_FAILED` | wiring test asserted the injected run ends `failed` | test uses `stale_source` for failure assertions (#5); DESIGN §4 rule |
| 3 | `REPLAY_FAILED` | stale feedback made the model keep the feed raising "to preserve alerting" | prompt rule "fixed means rows land"; human re-queue resets the budget (#7) |
| 1′ | `REPLAY_FAILED,TESTS_FAILED` | replay failed any anomaly containing "schema" — the very string the prompt asks for; a test still pinned "missing key raises" | anomalies are informational; the missing-key behaviour is no longer pinned |

| 2′ | `TESTS_FAILED` | the model's own test hand-converted an epoch to a datetime and got it wrong; the gate fed back a traceback tail with no test name | feedback keeps the `FAILED`/`E` lines; prompt: build expected datetimes with the module's own call (#9) |
| 3′ | **`PASS`** | — | PR #10 opened, gate-merged, Cloud Build deployed; next run landed rows, both findings CLOSED |

Then one more defect, after the fix had already worked: the ledger's auto-close rule stamped the
closed findings `BENIGN "self-healed"` over the agent's `awaiting verification`, so FIXED was never
recorded (#11: self-heal only over an untriaged finding; the agent reclaims its own merged repair).

**Outcome (UTC, 2026-11-08/09):** injected 22:23 → `write_recency` OPENED 01:26 (MTTD 3h02m, the
3h SLA is the floor by design) → repair PR merged 02:18 → rows landing 02:24 → findings CLOSED 02:26
(1h00m after OPENED, of which ~50 min were the four repo-side defects above) → FIXED recorded 02:50
with PR #10 as evidence → disarmed 02:52, next run clean on the real `usd` key, all three detectors OK.
Zero human edits to the fetcher; every human touch was to the harness, the gate, or the tests.

Lessons: the gate must not contradict the prompt; a test that pins the exact failure the agent is
meant to repair turns every correct patch into `TESTS_FAILED`; the model cannot be trusted to do
arithmetic (epoch→datetime) inside a test; and an auto-rule that overrides agent state silently
rewrites who fixed what.

## Record — first scheduled drill, canary schema_rename, 2026-11-11

Injected 02:24Z, detected 04:26Z, three patches, all replayed cleanly, all rejected `TESTS_FAILED`,
ESCALATED at 06:26Z where FIXED was expected; the watchdog raised its alarm (#32). Attempts 1 and 3
were rejected by `tests/test_drills.py`, which asserted that a payload keyed `generated_w44` must
raise: the test pinned the exact failure the drill asks the agent to repair, the same defect as
attempt 1 of the class 2 drill above. Fixed in #33 (the test asserts the parser raises with no clock
at all). Attempt 2 was rejected by `tests/test_evals.py` (`flat-value-coingecko`); not explained, not
reproduced. The drill did what it is for: it found a defect in the repo's own tests before a real
schema change on a real feed did.

Attempt 2 was explained on 2026-12-04, in the next record: inside the job the gate's own test run was
asking for the agent-stage lease that the run calling the gate was holding.

## Record — second scheduled schema_rename drill, canary, 2026-12-02

Injected 02:24Z, detected 04:25Z (MTTD 121 min), three patches at 04:25Z, 05:24Z and 06:24Z, all
replayed cleanly, all rejected `REPLAY_PASSED,TESTS_FAILED`, ESCALATED at 06:24Z where FIXED was
expected (#48); the watchdog raised its alarm (#49). Model cost $0.0746. The same shape as 2026-11-11.
Two causes, found on 2026-12-04 by reading the recorded steps and replaying offline.

**Cause 1: inside the deployed job the gate could not pass any patch.** Attempt 2 kept the parser
failing loudly, got past `tests/test_drills.py`, and was rejected by `tests/test_evals.py`
(`flat-value-coingecko`: "triage: expected 'flat_value -> escalate', got None"), exactly as attempt 2
was on 2026-11-11. How: `deploy.sh` sets `PIPELINEAGENT_SITE_BUCKET` and `PIPELINEAGENT_PAYLOAD_BUCKET`
to one bucket; the run that calls the gate holds the agent-stage lease in it (`lease.py`, #28); the
gate's nested pytest inherited the job's environment; `evals.observe` cleared the payload bucket only,
and the lease falls back to the site bucket. So every scenario replay asked for the lease its own
caller held, was refused, skipped its agent stage, and came out with no triage. `flat-value-coingecko`
is only the first scenario in a run that stops at its first failure. The scenario evals joined the
suite in #24 and the lease arrived in #28, both on 2026-11-10: from that day the live gate passed 0 of
6 attempts. With no bucket variables the suite passes, which is why this was never seen outside the job.

Reproduced offline with a stand-in for the lease store: the gate's own test command, both variables
set, the lease held, gives the failure text above. Under the same settings the other tests also tried
to archive their test payloads to the job's bucket.

Fix: the gate gives its test run the environment minus every setting of the job (`gate.suite_env`,
`gate.LIVE_ENV`), and `evals.observe` clears the site bucket too. The second change alone is not enough:
with it the nested suite still fails under the job's settings, in `tests/test_learn.py`. Checked end to
end in a tree laid out like the image (what the Dockerfile copies, no `.git`, Python 3.12), under the
job's settings with the lease held: before, a correct minimal repair of the canary is rejected with the
text above; after, it passes, and the lease is untouched.

**Cause 2 (not fixed in #51; changed on 2026-12-04, see below): attempts 1 and 3 rewrote more than the rename.** The canary payload is about
147 KB. The patch prompt shows its first 4,000 bytes, and the parser's error lists the first 12 keys in
sorted order; `summary` is the last key of the payload and is in neither. The model's explanations say
"no 'summary' key" and describe taking the counts from `grid`; attempt 3 falls back "to the current
time ... instead of raising a ValueError". `tests/test_drills.py` (the parser must fail loudly with no
clock at all) rejected both, and was right to. This is read from the recorded explanations; the patches
themselves were not inspected. A minimal repair (accept a renamed `generated_*` key, still raise with
none) passes the gate.

Also visible in #48: the issue text keeps 200 characters of each step, which cuts off the name of the
failing test, and the attempts are listed twice.

Changed on 2026-12-04, after #51. None of it has been tried with a model or in the deployed job; the next
scheduled schema_rename drill (the week of 2026-12-23) is the first live test of all of it.
- What the model is shown: a payload that does not fit is given as its two ends with the size of the gap
  stated (`agent.payload_view`), and the prompt no longer calls it "first bytes". Whether the model then
  writes the smaller patch is not known. The canary's error still lists 12 of the page's 18 keys: that text
  lives in the module the agent rewrites, and a test that pinned it would reject correct repairs, which is
  the mistake of 2026-11-11.
- What a person is shown: the issue carries each step whole. The attempts are still listed twice.

Still to do by a person: settle the alarm (`pipelineagent dispose drill:canary_selfcheck:2026120202
FIXED --who <you> --note ... --evidence-ref <PR url>`) once the fix is deployed. The next scheduled
schema_rename week is 2026-12-23; a manual drill (`PIPELINEAGENT_INJECT=canary_selfcheck=schema_rename`)
checks it sooner.

Lesson: a check has to be run once in the place where it really runs. The suite was green everywhere
except inside the job, and the job is the only place the gate runs it.
