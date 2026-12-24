---
name: project-sydney-fabric
description: Project-specific Microsoft Fabric (Pure Python Notebook / Delta Lake), dbt-duckdb, Power BI PBIP/TMDL, and Sydney Weather + TfNSW domain rules for au-fabric-medallion-mcp. Extends skills/core-data-qa/SKILL.md.
---

# Microsoft Fabric & Sydney Domain Adapter Skill

> **Prerequisite**: Always load and enforce `skills/core-data-qa/SKILL.md` first. This file adds Microsoft Fabric, Power BI, and Sydney domain-specific rules for `au-fabric-medallion-mcp`.

## 1. Local-First FinOps & Fabric `dbt-duckdb` / Delta Conventions (see `ADR-003`)
- **Local-First Development & State Ownership**: Develop and validate 95% of transformation logic locally on Python 3.12 using **`dbt-duckdb` + `deltalake`** (`requirements-dev.txt` + pinned `constraints-dev.txt`) and `pytest` before running thin **Microsoft Fabric Pure Python Notebooks** (2 vCores / 16 GB default single-node compute). **Delta Lake tables are the system of record; DuckDB is disposable compute rebuilt from Bronze on each run** — no transformation or SCD2 history may depend on DuckDB file state surviving across runs.
- **DuckDB UTC Session Pinning**: Always pin `settings: {TimeZone: UTC}` in `transform/profiles.yml` so `CAST(TIMESTAMPTZ AS DATE)` and `EXTRACT(hour ...)` produce identical results across Sydney Windows workstations, UTC Linux CI, and Fabric notebooks.
- **Delta Lake Storage, Idempotency & Direct Lake Rules (`deltalake`)**:
  - **Business Silver & Gold tables**: Persist via `deltalake.DeltaTable.merge(...)` on composite non-null UTC business keys. Within each incoming `_batch_id`, evaluate rejection rules first, then deduplicate passing rows by Bronze file position (keeping the row furthest down the file, since all rows in a batch share one `_ingestion_ts_utc`, and routing earlier duplicates to `silver_quarantine`). Across batches, the row with the latest `_ingestion_ts_utc` wins (ties broken by greatest `_batch_id`) regardless of processing order. Assert key uniqueness on the Delta table *after* `MERGE` (`deltalake` inserts duplicate source rows without error into an empty target).
  - **Quarantine & Audit tables (`silver_quarantine`, `audit_pipeline_runs`)**: NEVER use business-key `MERGE` (SQL `NULL = NULL` is false, causing NULL-key rows to duplicate on every replay). Persist via atomic per-batch replace — `write_deltalake(..., mode="overwrite", predicate="source_table = '<src>' AND _batch_id = '<batch_id>'")` — and execute the replace even when a batch has zero rejected rows so stale rows from an earlier run are cleared. Validate `_batch_id` against `BATCH_ID_PATTERN` before interpolating into predicates.
  - **Direct Lake Timestamp & Protocol Guardrail**: Every timestamp column written to Delta MUST be **`TIMESTAMPTZ`** (UTC instant). NEVER write a DuckDB naive `TIMESTAMP` (e.g., from `ts_utc AT TIME ZONE 'Australia/Sydney'` or `CAST(current_timestamp AS TIMESTAMP)`) to Delta — `deltalake` writes it as `timestamp_ntz`, bumping protocol to reader `3` / writer `7` (`timestampNtz`), which is unsupported by Power BI Direct Lake and SQL analytics endpoints. Use `date_key` / `hour` / commute-band keys or `VARCHAR` (`event_ts_sydney`) for Sydney reporting, and assert `dt.protocol().min_reader_version == 1` and zero `timestamp_ntz` columns in tests.
  - **Per-Batch Reconciliation**: Enforce `bronze_batch_rows == rows_offered_to_merge + rows_quarantined` per `_batch_id` from independent sources (Bronze Parquet vs. accepted rows vs. stored `silver_quarantine`) plus `distinct_accepted_keys == silver_rows`.
  - **Non-Deprecated APIs & File Hygiene**: Use `con.execute(...).to_arrow_table()` (DuckDB) and `DeltaTable.to_pyarrow_table(engine="datafusion")` (`deltalake >= 1.7`), backed by `tests/test_transform_smoke.py`. Copy that table into DuckDB (`CREATE TABLE x AS SELECT * FROM t`) before any query that filters it: filters pushed down to its `string_view` columns fail with the pinned versions. Run periodic `optimize.compact()` to keep active Parquet file counts below Direct Lake's 1,000-file guardrail, and `vacuum(retention_hours=..., dry_run=False)` with an explicit retention window to delete superseded files and reclaim storage (`vacuum()` defaults to a dry run).
- **Notebook Portability**: Keep all SQL models in `transform/` and orchestration/contracts in `src/` so `fabric/workspace/*.Notebook/` wrappers remain thin and Git-diffable.

---

## 2. Project-Specific Merge Keys & Quarantine Rules

> **Single Source of Truth**: Executable schemas, bounds, rule evaluation order, merge keys, corridor centroids, `ANOMALY_WEATHER_BATCH_ID`, and entry-point signatures are defined in `src/quality/contracts.py`. Where prose below is less detailed, `src/quality/contracts.py` wins. Rules are evaluated in the exact listed order per source (first match wins; duplicate check runs last over rows that passed all earlier rules).

### 2.1 Open-Meteo Sydney Weather (`silver_weather_hourly`)
- **Merge Key**: `(corridor_code, event_ts_utc)` — rows with `event_ts_utc > _ingestion_ts_utc` (trailing daily forecast hours) are accepted with `is_forecast = true` and upgraded automatically on subsequent `past_days=2` `MERGE` runs.
- **Quarantine Rules** (verified via synthetic anomaly batch injection in tests):
  1. `WEATHER_NULL_KEY`: `corridor_code` or `event_ts_utc` is NULL.
  2. `TEMP_OUT_OF_BOUNDS`: `temperature_2m` outside `[-15.0, 55.0]` °C.
  3. `HUMIDITY_OUT_OF_BOUNDS`: `relative_humidity_2m` outside `[0.0, 100.0]` %.
  4. `NEGATIVE_PRECIPITATION`: `precipitation` less than `0.0`.
  5. `WEATHER_DUPLICATE_IN_BATCH`: Duplicate merge key among valid rows within `_batch_id`.

### 2.2 TfNSW Sydney Trains GTFS-R v2 (`silver_train_delays`)
- **Auth**: `Authorization: apikey <TFNSW_API_KEY>` (strictly via env/GitHub Secrets).
- **Merge Key**: `(trip_id, stop_id, snapshot_ts_utc)` — `service_date` is derived from the Sydney calendar date of `snapshot_ts_utc` (the TfNSW feed omits `start_date`, `start_time`, `direction_id`, `vehicle_id`, and `stop_sequence`); `NULL` `arrival_delay_seconds` is accepted as `NULL`.
- **Quarantine Rules**:
  1. `TRAIN_NO_STOP_TIME_UPDATE`: Trip-level message (`trip_id` and `snapshot_ts_utc` present, all stop-level columns NULL).
  2. `PROTOBUF_DECODE_PARTIAL`: `is_partial_decode` is true with missing `trip_update` (both `trip_id` and `stop_id` NULL) or synthetic partial flag with non-null keys.
  3. `TRAIN_NULL_KEY`: `trip_id`, `stop_id`, or `snapshot_ts_utc` is NULL.
  4. `UNMATCHED_STOP_ID`: `stop_id` absent from all `raw_tfnsw_static_stops` batches.
  5. `DELAY_OUT_OF_BOUNDS`: `arrival_delay_seconds` outside `[-1800, 21600]` (more than 30 min early or 6 hours late).
  6. `TRAIN_DUPLICATE_IN_BATCH`: Duplicate merge key among valid rows within `_batch_id`.

### 2.3 TfNSW Live Traffic Hazards (`silver_traffic_hazards`)
- **Merge Key**: `(hazard_id, last_updated_ts_utc)` — read Bronze files with `union_by_name=true` (pre-2026-12-19 files carry `raw_properties_json`).
- **Quarantine Rules**:
  1. `HAZARD_NULL_KEY`: `hazard_id` or `last_updated_ts_utc` is NULL.
  2. `INVALID_SYDNEY_COORDS`: `latitude` outside `[-34.5, -33.3]` or `longitude` outside `[150.3, 151.6]` or NULL (primarily valid regional NSW incidents outside the Greater Sydney study box; classify as scope-filtered rather than corrupted data in reports).
  3. `HAZARD_DUPLICATE_IN_BATCH`: Duplicate merge key among valid rows within `_batch_id`.

---

## 3. Gold Layer & Power BI Semantic Model (TMDL / DAX) Standards
- **Conformed Dimensions & Facts**:
  - `dim_date`: Must include **Australian Financial Year** (`FY` July–June, e.g., `FY2027`), NSW Public Holiday flag, and Southern Hemisphere seasons.
  - `dim_time_hour`: Must classify Sydney commute bands (`AM_PEAK` 07:00–09:30, `PM_PEAK` 16:30–19:00, `OFF_PEAK`) based on `Australia/Sydney` local time.
  - `dim_station_scd2`: Track changes in `stop_name`, `route_line`, `corridor_code`, `lat`, `lon` via a deterministic window-function `dbt` model (`LAG` / `LEAD` over `snapshot_ts_utc`, `TIMESTAMPTZ` validity columns, closing stops absent from later captures; no `dbt snapshot`). Derive `route_line` from each stop row's own `route_lines` (first suburban `T1–T9`, then other passenger lines, excluding `Non Revenue` / `Out Of Service`), and compute `station_sk` using truncated integer epoch milliseconds of `valid_from_utc`.
  - Take a train's line from its `route_id`, looked up in the archived static GTFS `routes.txt`, never from the station's `route_line`. Open-Meteo `precipitation` is the sum of the preceding hour; temperature, humidity and wind are instant values.
  - `fact_train_delays`: Deduplicate Silver snapshots to `(trip_id, service_date, stop_id)` (latest `snapshot_ts_utc` per `ADR-002` §2.3) so multi-snapshot trips are never double-counted in Power BI.
- **TMDL & DAX Discipline**:
  - Store Power BI semantic model and report definitions under `fabric/workspace/` in clean PBIP / TMDL / PBIR format for Git diff readability, AI-Ready Copilot/Data Agent descriptions (`///` comments, `isHidden` technical keys, synonyms), and cross-model DAX review.
  - Use explicit DAX measures (never implicit aggregations); format percentages and delay minutes consistently; document formulas and sampling caveats in `docs/DATA_DICTIONARY.md`.

---

## 4. Fabric & Domain Technical Notes
- **v1 Scope Freeze**: Do not add AEMO or TfNSW Service Alerts before v2.
- Always cast TfNSW Protobuf epoch timestamps (`int64`) explicitly to UTC `TIMESTAMPTZ` before deriving `Australia/Sydney` local columns, and cast SQL numeric literals explicitly to `DOUBLE` when aligning with Parquet `float64` schemas.
