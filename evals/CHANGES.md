# Scenario answer changes

A scenario's `expect` block is a recorded fact with an origin (a drill, a finding, a PR). Changing or
removing one needs a line here naming the scenario id and why; `tests/test_evals.py` compares every
scenario with its version at the merge-base and fails otherwise. Adding scenarios needs no entry.

| date | scenario id | change | why |
|---|---|---|---|
| 2026-12-04 | green-job-dead-data-ieso | one step added at 49h; `opened` gains `head_lag`; `opened_at_h` is 49 for both axes (was `write_recency: 31`); `disposition` is ESCALATED for both | the SLA it exercises went from 30h to 48h (ops/SLA_CHANGES.md, `ieso_ontario_demand/write_recency_max_hours`). At 48h the write recency no longer fires before the head lag (54h since the newest hour in the file, which is 7h old when this scenario captures it), so on a frozen file the two open in the same run and the agent joins them into one escalation. The drill it records (2026-11-10, finding `d74d98efc2f880ab`) was detected at 30.0h under the SLA of that day; the triage and the escalation are unchanged. Its counterpart, `healthy-daily-ieso-fetched-before-it-published`, shows why 30h could not stay: up to hour 31 the two scenarios are the same observations with opposite answers. |
| 2026-12-04 | schema-drift-fred-collateral-change, schema-drift-fred-good-patch, schema-drift-fred-patch-still-raises | last step moved from 90h to 121h; no answer changed | the SLA whose breach starts these repairs went from 80h to 120h (ops/SLA_CHANGES.md, `fred_dgs10/write_recency_max_hours`), so a fetcher that fails on every run is now picked up at 121h in these scenarios, not at 90h. |
