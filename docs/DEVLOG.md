# Engineering Development Log (`au-fabric-medallion-mcp`)

> Structured in **STAR** format (Situation, Task, Action, Result) to document architectural decisions, verification evidence, and engineering trade-offs across project phases.

---

## Phase 0: Project Charter, Governance & AI Guardrails
- **Status**: Completed
- **Summary**: Froze v1 scope (`docs/PLAN.md`), established AI agent handoff rules (`AGENTS.md`), split platform-agnostic (`skills/core-data-qa/SKILL.md`) vs. Fabric-specific (`skills/fabric-adapter/SKILL.md`) skills, defined the Gemini 4 vs. Claude Opus 5.5 A/B benchmark (`docs/BENCHMARK.md`), and configured repository hygiene (`.gitignore`).

---

## Phase 1: Local Core, Dual Ingestion & 30-Day Snapshot Activation
- **Date**: 2026-12-19
- **Status**: Completed

### Situation
To answer how Greater Sydney weather impacts Sydney Trains delays and Live Traffic incidents during peak commute hours without incurring cloud ingestion costs, the platform required both a multi-year weather baseline (Open-Meteo) and a 30-day automated capture mechanism for ephemeral Transport for NSW (TfNSW) real-time feeds — while keeping `main` free of binary data artifacts and avoiding Australia/Sydney Daylight Saving Time (DST) key collisions.

### Task
1. Initialise Git (`main` + isolated orphan `data-snapshots` branch), scaffold the full Medallion repository structure, and author `ADR-001`.
2. Build a reusable, v2-extensible Bronze extraction framework (`src/ingestion/base_extractor.py`) and three production-grade extractors:
   - `open_meteo_extractor.py` (3-year Archive API backfill + daily Forecast `past_days=2` incremental).
   - `tfnsw_trains_extractor.py` (GTFS-R v2 Protobuf with `Authorization: apikey <TFNSW_API_KEY>`).
   - `tfnsw_hazards_extractor.py` (Live Traffic Hazards GeoJSON).
3. Configure `.github/workflows/scheduled_ingest.yml` to run 3x daily (aligned with Sydney AM Peak, PM Peak, and Daily Reconciliation) and commit Parquet snapshots exclusively to `data-snapshots`.
4. Verify everything locally via `.venv`, `pytest`, and live Open-Meteo API extraction before pushing to GitHub.

### Action
- **Reusable Base Framework (`src/ingestion/base_extractor.py`)**: Implemented `BaseExtractor` with `urllib3` exponential backoff retries (HTTP `429/5xx`), polite request throttling, strict credential redaction (`sanitize_headers` masks `Authorization` / `X-API-Key` in logs and HTTP exceptions), `require_env_var` (`MissingSecretError`), UTC audit metadata injection (`_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`), and Snappy-compressed Parquet persistence partitioned by `ingestion_date=YYYY-MM-DD`.
- **Open-Meteo Extractor (`src/ingestion/open_meteo_extractor.py`)**: Requested `timezone=GMT` across 4 Sydney corridors (`SYD_CBD`, `SYD_PARRAMATTA`, `SYD_HORNSBY`, `SYD_CAMPBELLTOWN`), anchored Archive backfill `end_date` to `today_utc - 5 days` to avoid ERA5 archive lag nulls, and derived reporting-only `event_ts_sydney` (`Australia/Sydney` ISO-8601 with explicit `+10:00`/`+11:00` offset).
- **TfNSW Extractors (`tfnsw_trains_extractor.py`, `tfnsw_hazards_extractor.py`)**: Decoded GTFS-R v2 Protobuf (`gtfs-realtime-bindings`) and Live Traffic GeoJSON (`[lon, lat]` unwrapping for `Point`/`LineString`, epoch ms/s -> UTC). Preserved partial Protobuf entities (`is_partial_decode=True`) and dirty GeoJSON records (missing IDs / out-of-Sydney coords) in Bronze to honour Zero Silent Drops.
- **Automated Snapshot CI (`.github/workflows/scheduled_ingest.yml`)**: Configured `workflow_dispatch` + 3 UTC cron schedules (`0 21 * * *`, `30 6 * * *`, `0 12 * * *`) with explicit AEDT/AEST offset comments, upfront `TFNSW_API_KEY` secret validation, concurrency lock, and branch-hygiene assertion guaranteeing commits target only `data-snapshots`.
- **Automated Verification (`tests/test_pipeline.py`)**: Authored 10 unit tests covering header redaction, NSW April DST fallback boundary, backfill/incremental URL builders, missing API key CLI exit codes, valid + partial Protobuf decoding, corrupt Protobuf handling, and valid + dirty GeoJSON parsing.

### Result & Verification Proof
- **Unit Test Suite**: `pytest tests/test_pipeline.py -v` -> **10 passed in 9.53s** (0 failures, 0 warnings).
- **Live Open-Meteo Incremental (`--mode incremental --past-days 2`)**: **288 rows** across 4 corridors (`2026-12-16 00:00Z` to `2026-12-18 23:00Z`).
- **Live Open-Meteo 3-Year Backfill (`--mode backfill --years 3`)**: **105,312 rows** across 4 corridors (`2023-12-13 00:00Z` to `2026-12-13 23:00Z`, 26,328 rows/corridor, **0 nulls** across all 5 weather metrics) compressed to **1.05 MB** Snappy Parquet.
- **DST Verification**: Confirmed live backfill preserved `2026-04-04T15:00:00Z -> 2026-04-05T02:00:00+11:00` (AEDT) and `2026-04-04T16:00:00Z -> 2026-04-05T02:00:00+10:00` (AEST) as distinct UTC keys.
- **Repository Hygiene**: Verified `git check-ignore` blocks `.venv/`, `data/bronze/*`, `*.parquet`, and `docs/LEARNING_GUIDE.md`.
- **End-to-End CI Activation**: Pushed `main` and orphan `data-snapshots` to GitHub, configured `TFNSW_API_KEY` Repository Secret, and verified a green `workflow_dispatch` (`open_meteo_mode=backfill`) execution of `.github/workflows/scheduled_ingest.yml` committing live Open-Meteo + TfNSW Trains + TfNSW Hazards Parquet snapshots exclusively to `data-snapshots`.
- **Self-Improvement Loop Closed**: Promoted 2 approved Phase 1 guardrails (`LL-002` `tzdata` pinning; `LL-003`/`LL-004` payload-level `_raw_payload_hash` and zero-drop Bronze parsing) into `skills/core-data-qa/SKILL.md`.

### Key Trade-Offs
- **Payload-Level `_raw_payload_hash`**: Hashing raw HTTP response bytes per API call instead of per-row unique hashes leverages Parquet dictionary/RLE encoding (keeping 105k rows at 1.05 MB for Git snapshot efficiency) while retaining full Bronze payload provenance.
- **UTC Cron Offset Across NSW DST**: Anchoring GitHub Actions cron schedules to AEDT (`08:00`, `17:30`, `23:00`) shifts runs by 1 hour during AEST winter (`07:00`, `16:30`, `22:00`), which remains comfortably inside Sydney AM/PM Peak and daily reconciliation windows without needing complex workflow self-gating logic.

---

## Phase 1.5: Ingestion Hardening & Architectural Peer-Review Remediation
- **Date**: 2026-12-19
- **Status**: Completed

### Situation
An architectural peer review of Phase 1 (after the first live `data-snapshots` run measured `34 KB` Trains Parquet and `143 KB` Hazards Parquet) highlighted six ingestion/observability gaps that would impact Phase 2–4 if left unaddressed: hash-only Bronze lacking raw replay bytes, 3x/day sampling missing final realised GTFS-R arrival delays, missing weekly Static GTFS (`raw_tfnsw_static_stops`) and undefined Station → Weather Corridor join logic, invisible 0-row/failed runs, lack of cron freshness alerting, and `Service Alerts` listed in `PLAN.md` without an extractor.

### Task
Harden Phase 1 before the 60-day snapshot window progresses so Bronze is genuinely replayable, observable, and directly aligned with Phase 2 Silver/Gold dependencies while preserving Git FinOps discipline.

### Action
- **Raw `.gz` Replay & Run Manifests (`src/ingestion/base_extractor.py`)**: Added deterministic gzipped raw payload archiving (`_raw_payloads/<table_name>/ingestion_date=.../*.gz`) for ephemeral TfNSW feeds (`.pb.gz`, `.geojson.gz`, `.stops_routes.json.gz`) and `< 1 KB` JSON run manifests (`_manifests/ingestion_date=.../*.json`) persisted on every `SUCCESS`, `EMPTY`, and `FAILED` run (with zero credential leakage).
- **Weekly Static GTFS Extractor (`src/ingestion/tfnsw_static_stops_extractor.py`)**: Targeted TfNSW's Sydney Trains–specific `v1/gtfs/schedule/sydneytrains` ZIP endpoint, extracting all `stops.txt` records enriched with sorted `route_line`/`route_lines` via `routes.txt` → `trips.txt` → `stop_times.txt` (propagating child platform routes to parent stations) while archiving only compact `stops.txt` + `routes.txt` JSON gzipped.
- **Architectural Decisions (`docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md`) & Scope Alignment (`docs/PLAN.md`)**: Formalised Haversine nearest-centroid Station → Corridor mapping with a `45.0 km` max-radius guardrail (`OUTSIDE_SYD_CORRIDORS` fallback), Gold final-observed-delay window semantics, and deferred `Service Alerts` explicitly to v2.
- **Peak Cadence & Freshness Observability (`.github/workflows/scheduled_ingest.yml`, `snapshot_healthcheck.yml`)**: Upgraded TfNSW live capture to 11x/day (every 30 min during AM/PM peaks at `:07`/`:37` off-hour offsets + daily reconciliation), decoupled Open-Meteo `incremental` to once daily and Static GTFS to weekly Sundays, ensured partial failures still commit `FAILED` manifests before failing CI, and added a daily 24h freshness/manifest healthcheck workflow.

### Result & Verification Proof
- **Expanded Unit Test Suite**: `pytest tests/test_pipeline.py -v` -> **14 passed in 0.92s** (verifying lossless `.pb.gz`/`.geojson.gz` decompression, `EMPTY` & `FAILED` manifest creation without API key leakage, Static GTFS route linkage & parent propagation, and bad-ZIP error handling).
- **Live End-to-End CI Verification (`origin/data-snapshots` commit `4f73e54`)**:
  - `scheduled_ingest.yml` Run #2 (`open_meteo_mode=none`, `run_static_gtfs=true`) -> **Success (38s)**:
    - `raw_tfnsw_train_trip_updates`: **1,073 rows** (`35.3 KB` Parquet, `13.0 KB` `.pb.gz`, `770 B` manifest).
    - `raw_tfnsw_traffic_hazards`: **56 rows** (`147.6 KB` Parquet, `83.6 KB` `.geojson.gz`, `767 B` manifest).
    - `raw_tfnsw_static_stops`: **1,213 rows** (`1,172` with routes; `65.9 KB` Parquet, `30.4 KB` `.stops_routes.json.gz`, `754 B` manifest).
  - `snapshot_healthcheck.yml` Run #1 (`max_age_hours=24`) -> **Success (11s)**: confirmed `0.02h` commit freshness and `SUCCESS=1, EMPTY=0, FAILED=0` across all 3 TfNSW sources.
- **Live Data Discovery (Feeding into Phase 2)**:
  - Live inspection of `raw_tfnsw_static_stops` confirmed regional stations (e.g., `Albury Station`, `Aberdeen Station`) appear inside the `sydneytrains` static bundle — directly validating ADR-002's `45.0 km` Haversine corridor guardrail (`OUTSIDE_SYD_CORRIDORS`).
  - Observed non-passenger labels (`Non Revenue`, `Out Of Service`) sorting alphabetically ahead of revenue lines (e.g., `Allawah Station`: `Non Revenue,Out Of Service,SCO,T4`); logged as `LL-006` so Phase 2 Gold `dim_station_scd2` prioritises passenger lines (`T1–T9`, `SCO`, `CCN`, `BMT`) for primary `route_line`.
- **Projected 60-Day Git Storage**: Based on measured live `origin/data-snapshots` sizes, 11x/day peak capture + `.gz` raw archives + manifests projects to ~`4–5 MB/day` (~`260–300 MB` over 60 days), well within GitHub repository limits.

---

## Phase 1.6: Continuous Capture Window, Self-Healing Hazards Cadence & Storage De-duplication
- **Date**: 2026-12-19
- **Status**: Completed (cross-model reviewed per `AGENTS.md` §5.6; proposal and review trail in `docs/proposals/2026-12-19-pre-phase2-proposal.md`)

### Situation
The first scheduled morning of the 11x/day peak-only cadence exposed three problems: (1) peak-only sampling has no off-peak control group, so a rain effect cannot be separated from a peak effect; (2) GitHub cron delivered 4 of 5 AM slots, ~30 minutes late with 26–55 minute gaps; (3) hazards snapshots cost `~231 KB` per run for ~55 rows and dominated storage.

### Task
Widen the capture window without exceeding Git storage limits, make lower-frequency hazards capture robust to delayed/dropped cron slots, and make capture completeness observable — without touching the trains/weather/static extractors mid-capture.

### Action
- **Schedule (`scheduled_ingest.yml`)**: 30 runs/day — `06:37`, every 30 min `07:07–18:37`, hourly `19:07–22:07`, `23:07` AEDT. `data-snapshots` is now checked out *before* extraction so the job can read prior manifests.
- **Manifest-driven cadence gate (`src/ingestion/cadence.py`)**: hazards are captured only when the last completed (`SUCCESS`/`EMPTY`) hazards manifest is `>= 45` minutes old. The decision depends on stored state, not on which cron fired, so a dropped slot self-heals on the next run; any error fails open (capture). Manual dispatch always captures.
- **Hazards Parquet de-duplication**: column-level inspection showed `raw_properties_json` was `128 KB` of `147 KB` and duplicated the archived `.geojson.gz`. The column is now omitted when the raw payload is archived (kept automatically when it is not) and the file uses ZSTD via a new `BaseExtractor.parquet_compression` attribute.
- **Capture completeness (`snapshot_healthcheck.yml`)**: reports completed vs scheduled runs per 24 h (30 Trains / ~17 Hazards) as warnings plus a job-summary table; staleness and all-FAILED remain the only hard failures.

### Result & Verification Proof
- `pytest tests/test_pipeline.py` -> **20 passed** (6 new: hazards column/compression behaviour with and without raw archiving; cadence gate skip, self-heal after dropped slot, FAILED/corrupt/other-table manifests ignored, UTC-midnight span, fail-open CLI).
- **Real-data validation**: re-parsing the live `.geojson.gz` from `data-snapshots` with the new extractor produced the same 54 rows with all structured columns identical to the committed Bronze file, at `16.3 KB` vs `147.7 KB`.
- **Cadence gate on live manifests**: returned `false` 26 minutes after the last hazards capture, `true` at 50 and 95 minutes, and `true` for a missing store / module error.
- **Workflow validation**: both YAML files parse; shell steps pass `bash -n`; cron expansion yields exactly 30 unique daily slots; the healthcheck script ran end-to-end against an export of `data-snapshots`.
- **Projected storage**: `~5–6 MB/day`, `~300–370 MB` over 60 days (weekday factor applied; to be re-measured on the first weekday).

### Key Trade-Offs
- **Hourly hazards**: an incident that opens and closes between two captures can be missed; accepted and documented because incidents carry `created`/`lastUpdated` timestamps and the fact grain is hazard × hour.
- **Bronze schema change mid-capture**: hazards files before/after 2026-12-19 differ by one column; Silver must read union-by-name. Chosen over keeping a 9× larger file for 60 days.
- **Warning-level completeness**: scheduler drops are outside the project's control, so they are measured and reported rather than failing the job.


---

## Phase 1.7: Trains Cadence Restoration — Oversampled Cron + Manifest-Driven Trains Gate
- **Date**: 2026-12-21
- **Status**: In review — implemented on `feat/t1-trains-cadence-gate`; cross-model review R1 done (Gemini 4 Neon: 0 Must fix, 4 Should fix, 5 Note) and its fixes applied (see "Review R1 Fixes" below); not complete until those fixes are re-checked and a 24 h post-merge delivery measurement is taken (task T1, Option A in `docs/proposals/2026-12-21-handoff-to-code.md`)

### Situation
Phase 1.6 scheduled 30 capture slots/day and assumed GitHub Actions would deliver them. Three days of run manifests on `data-snapshots` (@ `2a73702`) showed otherwise: Sunday 2026-12-20 delivered **20 of 30** runs (67%); across 40 intra-day gaps the median was **56 minutes** (min 27, max 75, only 4 gaps ≤ 35 min); the AM Peak received 3 snapshots on each morning instead of 5. All 90 manifests were `SUCCESS`, so the loss was scheduler delivery, not extraction. At ~55-minute gaps the `ADR-002` §2.3 analysis default (`prediction_lead_minutes <= 15`) would keep only a minority of trip-stop rows.

### Task
Restore an effective 30-minute Sydney Trains cadence without a new secret or third-party dependency, without changing any extractor mid-capture, and without growing Git storage through surplus runs.

### Action
- **Oversampled cron (`scheduled_ingest.yml`)**: 59 slots/day — every 15 min `06:37–18:52` AEDT, every 30 min `19:07–22:37`, plus the unchanged `23:07` reconciliation slot. The reconciliation cron string now lives in one job-level `RECONCILE_CRON` variable used by every branch that depends on it.
- **Trains gated on stored state**: the existing table-agnostic `src/ingestion/cadence.py` is reused with `--table-name raw_tfnsw_train_trip_updates --min-interval-minutes 20` (first proposed as 25; see "Review R1 Fixes"). On-time delivery gives exactly 30-minute captures; a dropped or late slot is recovered by the next slot ≤ 15 minutes later. The reconciliation slot and manual dispatch always capture trains. No change to `cadence.py` or any extractor.
- **Cheap skipped runs**: steps reordered to *checkout code → checkout `data-snapshots` → gate* on the runner's system `python3` (the gate is stdlib-only). Secret validation, Python setup, `pip install`, extraction and commit are all behind the gate output, so a run with nothing due exits green with no commit.
- **Fail-open at three levels**: gate CLI error ⇒ `true`; gate step failure ⇒ `continue-on-error` and every later condition is `!= 'false'`; missing output inside the extract step ⇒ capture.
- **Housekeeping**: `run_static_gtfs` dispatch default changed to `false` (each manual run was re-storing an identical ~100 KB static snapshot); healthcheck comments now describe capture targets rather than cron slots.

### Result & Verification Proof
- `pytest tests/test_pipeline.py` -> **25 passed** (5 new): 15-minute slots collapse to 30-minute captures; self-heal after a late and a dropped slot; a replay of real manifest timestamps including the shortest delivered gap (26.6 min) is never skipped; trains and hazards are gated independently; a workflow contract test (59 unique slots, `RECONCILE_CRON` equals the reconciliation cron entry, 15-minute daytime spacing, gate interval between one and two slot widths, gate precedes Python setup).
- **Gate step dry-run**: the step's shell script was extracted from the YAML and executed locally in 8 scenarios — both recent ⇒ nothing due; trains due only; hazards due only; reconciliation slot ⇒ trains forced; manual dispatch ⇒ both forced; snapshot store missing, `python3` crashing, and `python3` absent ⇒ all capture. All matched.
- **Real manifests**: the gate CLI against an export of `data-snapshots` returned `false` 12.5 minutes after the latest trains capture.
- **Weekday size re-measurement (closes a Phase 1.6 follow-up)**: Monday AM-peak trains ≈ `113 KB`/run vs ≈ `100 KB` at the weekend ⇒ factor `≈ 1.13×` (assumed `1.3–1.5×`); branch total `10.1 MB` / 272 files after three days.
- **Not yet verified**: the workflow has not run on GitHub Actions in this form; whether GitHub delivers more runs when more slots are scheduled is a hypothesis. Results of the two scheduled `snapshot_healthcheck.yml` runs were not inspected.

### Key Trade-Offs
- **Oversampling vs external scheduler**: oversampling needs no secret and no third party but depends on GitHub delivering a larger share of a denser schedule. The decision rule is explicit: below ~80% of 30 trains captures/day after 24 h, move to an external `workflow_dispatch` trigger.
- **Flat 20-minute interval**: evening trains can now be captured every 30 minutes instead of hourly (~34/day when on time, hard upper bound ~45/day) — more data for at most ~0.5 MB/day, in exchange for a single gate rule with no time-of-day branching.
- **Decision logic stays in shell**: the run/skip wiring was kept in the workflow step (verified by dry-run and a contract test) rather than moved into a new Python module, to keep the change to a workflow that is live mid-capture as small as possible.

### Review R1 Fixes (2026-12-21, after the cross-model review by Gemini 4 Neon)
Review record: `docs/worklog/2026-12-21-T1-review-gemini-4-neon.md` (on `main`). No `Must fix`; all four `Should fix` items and three of the notes were applied on the branch before merge, so that the 24 h measurement runs against the final configuration.
- **SF-1 — fail-open made visible**: the gate script now collects the gate's reasons and raises a `::warning::` when the CLI errors or fails open internally (`cadence.py` returns `true` with exit code 0 when it cannot read the manifests, so the step outcome alone would not show it); a separate step warns when the gate step itself failed; `snapshot_healthcheck.yml` gained an upper bound, `MAX_COMPLETENESS_PCT` = 150%.
- **SF-2 — interval 25 → 20 minutes**: the reviewer showed the margin at 25 was 0.1–1.0 minute against the shortest delivered gap and proposed 22; the author's re-run of the simulation reproduced the reviewer's numbers and showed 20 recovers slightly more captures with no gap under 20 minutes; the project lead chose 20.
- **SF-3 — `ADR-002` §2.6** rewritten for the 59-slot schedule in AEST. **SF-4 — `LL-011`** wording corrected.
- **N-1** health-check wording ("capture targets"), **N-3** contract assertions on the fail-open `if:` conditions, **N-4** units stated in `ADR-002` §3. **N-2** (Open-Meteo and static GTFS still depend on the single reconciliation slot) and **N-5** are recorded, not changed.
- **Tests**: `pytest tests/test_pipeline.py` -> **27 passed** (2 new: a late slot captures instead of leaving a long gap; the workflows alert when the gate fails open). The real-timestamp replay now uses a 3-minute gate-to-manifest margin and fails at 25. The gate step was dry-run again in 10 scenarios, including an unreadable snapshot store and a failing `python3`, which now both capture **and** warn.
- **Lessons**: `LL-012` (fail-open needs an alarm), `LL-013` (thresholds from error costs and a sensitivity check), `LL-014` (update every section that restates a changed decision).
