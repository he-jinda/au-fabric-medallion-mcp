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
