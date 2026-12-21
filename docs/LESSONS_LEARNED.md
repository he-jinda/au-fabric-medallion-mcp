# Lessons Learned Knowledge Base (`au-fabric-medallion-mcp`)

> Every non-trivial bug, platform quirk, or schema edge case encountered during development is logged here using the **`Error -> Root Cause -> Fix`** format and fed back into `skills/core-data-qa/SKILL.md` or `skills/fabric-adapter/SKILL.md` during the phase-end self-improvement loop.

---

## Phase 1 Lessons

### [LL-001] MSYS2 Git Fails Inside Windows Sandbox (`NtCreateDirectoryObject: 0xC0000022`)
- **Error**: Running bare `git` on Windows resolved to `c:\devkitPro\msys2\usr\bin\git.exe` and terminated with `fatal error - NtCreateDirectoryObject(\BaseNamedObjects\msys-2.0S5-...): 0xC0000022`.
- **Root Cause**: The system `PATH` placed `devkitPro` MSYS2 binaries ahead of native Git for Windows (`C:\Program Files\Git\cmd\git.exe`). MSYS2's Cygwin-derived POSIX emulation layer attempts privileged kernel namespace calls blocked in restricted sandboxes.
- **Fix**: Invoke Git for Windows explicitly (`C:\Program Files\Git\cmd\git.exe`) or reorder Windows `PATH` so `C:\Program Files\Git\cmd` precedes MSYS2 entries.
- **Target Skill**: Local Windows developer environment note.

### [LL-002] Python `zoneinfo.ZoneInfo("Australia/Sydney")` Dependency on Windows
- **Error**: Calling `ZoneInfo("Australia/Sydney")` on Windows without IANA timezone packages raises `ZoneInfoNotFoundError: 'No time zone found with key Australia/Sydney'`, even though the identical code passes on Linux GitHub Actions runners and Microsoft Fabric Spark pools.
- **Root Cause**: Python's standard library `zoneinfo` delegates to the OS timezone database on Linux/macOS, whereas Windows does not ship an IANA tzdb.
- **Fix**: Explicitly include `tzdata>=2024.1` in `requirements.txt` so local Windows development and Linux CI produce identical AEDT/AEST offsets.
- **Target Skill**: Candidate guardrail for `skills/core-data-qa/SKILL.md`.

### [LL-003] Open-Meteo Archive Lag & Parquet Payload-Hash Compression
- **Error / Risk**: Querying Open-Meteo Archive API (`/v1/archive`) with `end_date=today` returns trailing `NULL` weather metrics (due to ERA5 ~2–5 day reanalysis lag); separately, storing per-row unique hashes in Bronze Parquet inflates file size across 100k+ rows.
- **Root Cause**: Historical weather reanalysis models require 2–5 days to finalise, while per-row random/unique 64-char hex strings defeat Parquet dictionary and RLE encoding.
- **Fix**: Default backfill `end_date` to `today_utc - 5 days` (verified **0 nulls across 105,312 rows**) and bridge the final 2–5 days via daily Forecast `past_days=2` incremental runs. Store `_raw_payload_hash` as SHA-256 of raw HTTP response bytes, compressing 105,312 rows × 15 columns to **1.05 MB** Snappy Parquet.
- **Target Skill**: Candidate guardrail for `skills/core-data-qa/SKILL.md`.

### [LL-004] Preserving Partial Protobuf & Dirty GeoJSON Records in Bronze
- **Error / Risk**: Silently skipping `TripUpdate` entities with empty `stop_time_update` lists or GeoJSON features with `LineString`/missing geometry or missing `id` causes Bronze row counts to under-report real-world feed defects, breaking downstream `Bronze == Silver + Quarantine` reconciliation.
- **Root Cause**: Real-world TfNSW GTFS-R v2 and Live Traffic feeds regularly contain partial entities, regional (non-Sydney) incidents, and `[longitude, latitude]` coordinate arrays across mixed GeoJSON geometry types.
- **Fix**: Preserve every entity/feature in Bronze (emitting `is_partial_decode=True` for incomplete TripUpdates and safely unwrapping nested GeoJSON coordinates without filtering) so Phase 2 Silver Quarantine owns 100% of data quality classification.
- **Target Skill**: Candidate guardrail for `skills/core-data-qa/SKILL.md` (Zero Silent Drops at Bronze boundary).

---

## Applied Skill Guardrail Upgrades (Phase 1 — Approved & Merged)
Per `AGENTS.md` Section 5.4, the following 2 platform-agnostic guardrails were approved by the user and applied to `skills/core-data-qa/SKILL.md`:
- [x] **Cross-Platform IANA Timezone Dependency (`LL-002`)**: *"When using Python `zoneinfo` for UTC-to-local conversions, always pin `tzdata` in project dependencies so Windows local dev and Linux CI/Fabric produce identical DST transitions."*
- [x] **Bronze Payload-Level Provenance & Zero-Drop Parsing (`LL-003`, `LL-004`)**: *"Compute `_raw_payload_hash` as SHA-256 of the raw API response payload (enabling Parquet dictionary compression while preserving replayability), and never silently drop malformed/partial entities during Bronze parsing — emit nullable fields/flags so Silver Quarantine performs 100% of rejection accounting."*

---

## Phase 1.5 Lessons (Peer-Review Hardening)

### [LL-005] Hash-Only Bronze vs. True Raw Replayability & Silent 0-Row Blind Spots
- **Error / Risk**: Storing only `_raw_payload_hash` without archiving raw bytes meant any future parser defect in ephemeral GTFS-R v2 Protobuf or Live Traffic GeoJSON could not be replayed; similarly, skipping Parquet writes on 0-row feeds without writing a run manifest made `EMPTY` feeds indistinguishable from missed/failed runs.
- **Root Cause**: Treating parsed Bronze Parquet + payload hash as sufficient for replayability, and coupling observability strictly to non-empty data outputs.
- **Fix**: Persisted deterministic gzipped raw payloads (`_raw_payloads/*.gz`) for ephemeral TfNSW sources and wrote `< 1 KB` JSON run manifests (`_manifests/*.json`) on every `SUCCESS`, `EMPTY`, and `FAILED` run, backed by a daily freshness/manifest healthcheck workflow (`snapshot_healthcheck.yml`).
- **Target Skill**: Candidate guardrail for Phase 2 review (`skills/core-data-qa/SKILL.md`).

### [LL-006] Live TfNSW `sydneytrains` Static GTFS Contains Regional Stations & Non-Revenue Route Labels
- **Error / Risk**: Live inspection of `raw_tfnsw_static_stops` (1,213 rows landed on `data-snapshots` commit `4f73e54`) revealed two real-world data quirks: (1) far-regional stations like `Albury Station (-36.08, 146.92)` and `Aberdeen Station (-32.16, 150.89)` are bundled in `v1/gtfs/schedule/sydneytrains`; and (2) operational route labels (`Non Revenue`, `Out Of Service`) sort alphabetically ahead of passenger lines (e.g., `Allawah Station` -> `Non Revenue,Out Of Service,SCO,T4`), causing naïve alphabetical first-pick to assign `route_line = "Non Revenue"`.
- **Root Cause**: TfNSW shares its rail timetable feed across Sydney Trains and NSW TrainLink / depot positioning trips without pre-filtering by Greater Sydney geography or passenger-only service classes.
- **Fix**: Keep Bronze raw and unfiltered (Zero Silent Drops), enforce ADR-002's `45.0 km` Haversine guardrail (`OUTSIDE_SYD_CORRIDORS`) in Silver/Gold, and deprioritise/exclude `Non Revenue` and `Out Of Service` labels when selecting primary `route_line` for `dim_station_scd2` in Phase 2.
- **Target Skill**: Candidate Sydney-domain guardrail for `skills/fabric-adapter/SKILL.md`.

---

## Pre-Phase 2 Lessons (Cross-Model ADR Review)

> Both issues below were **not** caught by the authoring agent. They surfaced only through an independent review by a different AI model plus validation against live `data-snapshots` data — the basis for the Cross-Model Review Gate added to `AGENTS.md` Section 5.

### [LL-007] Distance-Only Geographic Mapping Accepted Without Real-Data Validation
- **Error**: ADR-002 v1 assigned stations to weather corridors by Haversine nearest centroid with a 45 km cap. Run against the live `raw_tfnsw_static_stops` snapshot (377 stations), it mapped Intercity stations with materially different coastal / escarpment / mountain weather into Sydney corridors: `Wollongong` (40.8 km → `SYD_CAMPBELLTOWN`), `Gosford` (38.3 km → `SYD_HORNSBY`), `Springwood` (42.4 km → `SYD_PARRAMATTA`). Shrinking the radius to ~25 km would instead have dropped genuine T1/T5 stations (`Penrith` 29.1 km, `Richmond` 33.2 km). Evaluating eligibility per platform would also have split `Central` / `Strathfield` across two corridors because of their Intercity-only platforms.
- **Root Cause**: The rule was designed from centroid coordinates and intuition, then marked `Accepted` without executing it against real data or listing boundary cases. A single numeric threshold cannot separate "geographically close" from "operationally and climatically in scope".
- **Fix**: ADR-002 §2.2 revised — roll platforms up to stations (`COALESCE(parent_station, stop_id)`), require a `^T[1-9]$` line at station level, then nearest centroid with 45 km as a safety net. Validated on the same snapshot: 160 in scope, 217 `OUTSIDE_SYD_CORRIDORS`, max in-scope 33.2 km, `Central` / `Strathfield` each in a single corridor; validation numbers recorded inside the ADR.
- **Regression Test (pending Phase 2 code)**: `tests/test_corridor_mapping.py` — assert `Wollongong`, `Gosford`, `Springwood` → `OUTSIDE_SYD_CORRIDORS`; `Penrith`, `Richmond` → `SYD_PARRAMATTA`; all platforms of `Central` share one `corridor_code`; a platform with NULL `parent_station` is treated as its own station.
- **Target Skill**: Applied to `skills/core-data-qa/SKILL.md` (Evidence-Based Rule Acceptance).

### [LL-008] De-duplication Partition Missing the Period Key for Recurring Identifiers
- **Error**: ADR-002 v1 specified `ROW_NUMBER() OVER (PARTITION BY trip_id, stop_id ORDER BY snapshot_ts_utc DESC)` to pick the latest delay observation across a 60-day window. GTFS `trip_id` values can recur on every service day, so this would collapse the same scheduled trip from different days into one row, silently discarding ~59 days of observations per trip-stop. Separately, the column was labelled "final realised delay" although a 30-minute snapshot is still a GTFS-R *prediction*.
- **Root Cause**: Treating a source identifier as globally unique when it is only unique within a period (service day), and naming a metric by its intended meaning rather than its measured meaning.
- **Fix**: ADR-002 §2.3 revised — partition by `(trip_id, service_date, stop_id)` with `service_date = COALESCE(start_date, DATE(event_ts_sydney))`; renamed to `latest_observed_delay_seconds` and added `prediction_lead_minutes`, with analysis defaulting to `prediction_lead_minutes <= 15`.
- **Regression Test (pending Phase 2 code)**: `tests/test_gold_train_delays.py` — the same `trip_id` + `stop_id` on two different service dates must yield **two** Gold rows; within one service date, the latest `snapshot_ts_utc` wins.
- **Target Skill**: Applied to `skills/core-data-qa/SKILL.md` (Period-Scoped Identifiers).

---

## Applied Skill Guardrail Upgrades (Pre-Phase 2 — Approved & Merged)
Per `AGENTS.md` Section 5.4, the following 2 platform-agnostic guardrails were approved by the user and applied to `skills/core-data-qa/SKILL.md`:
- [x] **Evidence-Based Rule Acceptance (`LL-007`)**: *"Any mapping, classification, threshold, or join rule MUST be executed against real (or representative sample) data before being marked Accepted, with the resulting distribution and named boundary cases recorded in the ADR or PR, and the boundary cases encoded as regression tests."*
- [x] **Period-Scoped Identifiers (`LL-008`)**: *"Before de-duplicating, merging, or windowing on a source identifier, confirm its uniqueness scope. If it can recur across periods (service days, billing cycles, batches), the partition or key MUST include the period key; name metrics by what is actually measured."*

---

## Phase 1.6 Lessons (Capture Window & Hazards Cadence)

### [LL-009] Raw Payload Silently Stored Twice — Diagnose Size by Column Before Optimising
- **Error**: Hazards Bronze cost `~231 KB` per run for ~55 rows. The reviewing model attributed the size to GeoJSON polyline geometry; the authoring estimate assumed payload-hash de-duplication would help. Both were wrong: 5 consecutive runs produced 5 different payload hashes, and Parquet column metadata showed `raw_properties_json` alone was `128 KB` of `147 KB`, duplicating the archived `.geojson.gz`.
- **Root Cause**: Phase 1.5 added raw `.gz` archiving for replayability without removing the earlier per-row raw JSON column that served the same purpose; size hypotheses were proposed from intuition rather than measurement.
- **Fix**: Omit `raw_properties_json` when the raw payload is archived (retain it when archiving is off) and write hazards with ZSTD — `147.7 KB → 16.3 KB` on the same payload, structured columns identical.
- **Regression Test**: `test_tfnsw_hazards_geojson_extract_archives_raw_gz_and_preserves_dirty_rows` (column absent, ZSTD) and `test_tfnsw_hazards_keeps_raw_properties_when_raw_archive_disabled`.
- **Target Skill**: Applied to `skills/core-data-qa/SKILL.md` §2 (Bronze layer: raw payload stored once per layer; measure before optimising).

### [LL-010] Scheduler Slots Are Not Guaranteed — Gate on Stored State, and Beware Unrepresentative Samples
- **Error / Risk**: On the first scheduled morning GitHub cron ran 4 of 5 slots, ~30 minutes late (gaps 26–55 min). A first design for hourly hazards keyed on the cron string (`:07` runs only) would have left a 2-hour hole whenever a `:07` slot was dropped, and would break silently if the cron text were reformatted. Separately, the storage estimate was measured on a Saturday and understated weekday volumes.
- **Root Cause**: Treating "which trigger fired" and "nominal slot time" as reliable facts, and extrapolating from a single unrepresentative sample.
- **Fix**: Hazards cadence is decided from the last completed run manifest (`src/ingestion/cadence.py`, fail-open); analysis uses `snapshot_ts_utc`, never nominal slot times; capture completeness is reported daily; storage estimates carry a weekday factor and a re-measure follow-up.
- **Regression Test**: `test_cadence_skips_recent_capture_and_self_heals_after_dropped_slot`, `test_cadence_ignores_failed_runs_other_tables_and_corrupt_manifests`, `test_cadence_cli_prints_only_true_or_false`.
- **Target Skill**: Applied to `skills/core-data-qa/SKILL.md` §1 (State-Driven Scheduling, Fail-Open).

---

## Applied Skill Guardrail Upgrades (Phase 1.6 — Approved & Merged)
Per `AGENTS.md` Section 5.4, the following 2 platform-agnostic guardrails were approved by the project lead on 2026-12-21 and applied to `skills/core-data-qa/SKILL.md`:
- [x] **Raw Payload Stored Once; Measure Before Optimising (`LL-009`)**: *"Store each raw payload exactly once per layer; before optimising storage, measure size per column/file rather than guessing."*
- [x] **State-Driven Scheduling, Fail-Open (`LL-010`)**: *"Scheduling decisions (run/skip a source) must be derived from persisted run state, not from trigger identity or wall-clock assumptions, and must fail open."*


---

## Phase 1.7 Lessons (Trains Cadence Restoration)

### [LL-011] Nominal Schedule ≠ Delivered Schedule — Measure Delivery Before Designing Analysis Around a Cadence
- **Error**: Phase 1.6 scheduled 30 cron slots/day and `ADR-002` §2.3 built an analysis default on that cadence (`prediction_lead_minutes <= 15`). Run manifests on `data-snapshots` showed GitHub Actions delivered **20 of 30** slots on the first full day (67%), about one run per hour (median gap 56 min; 3 AM-peak snapshots instead of 5). `LL-010` had already recorded that slots can be dropped, but the fix then only hardened *which source runs*; the trains cadence itself was still assumed to equal the cron text.
- **Root Cause**: Treating a best-effort scheduler's configuration as the delivered sampling rate, and fixing a downstream analytical threshold before measuring the upstream delivery it depends on. One observed morning (4 of 5 slots) was read as "occasional drops" rather than extrapolated to a full day.
- **Fix**: Cron is now only a *trigger supply*: it oversamples (59 slots/day) and the capture decision for trains is made from stored run manifests (`>= 20` min since the last completed capture — first proposed as 25, see `LL-013` — fail-open), the same pattern as hazards. Delivery is measured against capture targets, with an explicit threshold (`< ~80%` of 30/day after 24 h) for switching to an external scheduler. The analysis default is flagged for re-justification if the cadence is not restored.
- **Regression Test**: `test_cadence_trains_gate_turns_15_minute_slots_into_30_minute_captures`, `test_cadence_trains_gate_self_heals_within_one_slot_after_dropped_or_late_run`, `test_cadence_trains_gate_never_skips_runs_at_the_measured_delivered_cadence`, `test_cadence_gates_trains_and_hazards_independently`, `test_scheduled_ingest_cron_oversamples_and_matches_reconcile_slot`.
- **Target Skill**: Candidate guardrail for `skills/core-data-qa/SKILL.md` — *"A configured schedule is a request, not a measurement. Before any metric, threshold, or grain depends on a sampling cadence, measure the delivered cadence from persisted run records over at least one full cycle, and state a numeric trigger for the fallback."* (pending approval; related to the `LL-010` rule "State-Driven Scheduling (Fail-Open)", which is already applied in `skills/core-data-qa/SKILL.md` §1 — if approved, extend that rule instead of adding a second one)

### [LL-012] A Fail-Open Path Without an Alarm Is a Silent Cost (Cross-Model Review R1, SF-1)
- **Error / Risk**: The trains gate failed open at three levels by design, and none of them told anyone. If the snapshot checkout or the gate broke on the runner, all 59 daily slots would capture (about twice the planned storage) while `scheduled_ingest.yml` stayed green and `snapshot_healthcheck.yml`, which only had a lower bound, reported 197% without a warning. `cadence.py` also fails open internally with exit code 0, so checking only the step outcome would still miss that path.
- **Root Cause**: Fail-open was treated as the end of the design ("data is never lost") rather than as a degraded state that has to be detected. Monitoring had only a lower bound because the failure seen so far was missing data, not surplus data. The author's dry-run tested that every failure path captures, not that it is visible.
- **Fix**: The gate script collects the gate's reasons and raises a `::warning::` on a CLI error or an internal fail-open; a separate step warns when the gate step itself failed (`continue-on-error` otherwise hides it); the health check gained `MAX_COMPLETENESS_PCT` (150%), set between normal operation and a stuck-open gate.
- **Regression Test**: `test_workflows_alert_when_the_cadence_gate_fails_open`; the fail-open contract of every gated step is asserted in `test_scheduled_ingest_cron_oversamples_and_matches_reconcile_slot` (review note N-3).
- **Found by**: Gemini 4 Neon (`docs/worklog/2026-12-21-T1-review-gemini-4-neon.md`); missed by the author (Claude Fable 5.2).
- **Target Skill**: Candidate extension of the "State-Driven Scheduling (Fail-Open)" rule in `skills/core-data-qa/SKILL.md` — *"Every fail-open path raises a warning, and monitoring has an upper bound as well as a lower bound."* (pending approval)

### [LL-013] Choose a Threshold From the Cost of Each Error and a Sensitivity Check, Not From the Midpoint (Cross-Model Review R1, SF-2)
- **Error / Risk**: The trains gate interval was set to 25 minutes because it lies "between one and two slot widths". After the ~0.7–1.5 minute delay between the gate and the manifest stamp, the shortest gap actually delivered (26.64 min) cleared it by 0.1–1.0 minute, and any slot that followed a late capture by 20–25 minutes would be skipped, leaving ~40–45 minutes instead of ~30.
- **Root Cause**: The value was justified by the on-time case only. The two errors were treated as symmetric, although one costs a longer gap in the data being collected and the other costs ~113 KB. No sensitivity run was done before fixing the number, and the author's own record listed the thin margin under "not verified" instead of resolving it.
- **Fix**: Interval lowered to 20 minutes after simulating 25 / 22 / 20 under on-time, moderate and heavy delay (`ADR-002` §2.3 records the numbers and the limits of the simulation).
- **Regression Test**: `test_cadence_trains_gate_late_slot_captures_instead_of_leaving_a_long_gap`; `test_cadence_trains_gate_never_skips_runs_at_the_measured_delivered_cadence` now replays the real timestamps with a 3-minute gate-to-manifest margin (it fails at 25).
- **Found by**: Gemini 4 Neon (same review; the reviewer proposed 22, the project lead chose 20).
- **Target Skill**: Candidate addition to "Evidence-Based Rule Acceptance" in `skills/core-data-qa/SKILL.md` — *"For a threshold, state what each kind of error costs and test at least two alternative values before fixing it."* (pending approval)

### [LL-014] When a Decision Changes, Every Section That Restates It Changes Too (Cross-Model Review R1, SF-3, SF-4)
- **Error**: T1 changed the schedule in `ADR-002` §2.3 but left §2.6 (AEST drift) describing the old 30-slot schedule, including a statement ("there is no `18:37` run") that the new schedule makes false. `LL-011` also called the `LL-010` guardrail "pending" after it had been applied on `main`.
- **Root Cause**: The author updated the sections the task named and did not search the document set for other places that restate the same facts; a branch cut before another branch merged kept wording that the merge made stale.
- **Fix**: §2.6 rewritten for the 59-slot schedule; `LL-011` wording corrected. Before finishing a change to a decision, search for the old values (`grep` for the numbers and times) across `docs/`, `AGENTS.md` and the workflows.
- **Regression Test**: `test_scheduled_ingest_cron_oversamples_and_matches_reconcile_slot` asserts that `ADR-002` states the same trains interval as the workflow. Prose such as §2.6 has no automated check.
- **Found by**: Gemini 4 Neon (same review).
