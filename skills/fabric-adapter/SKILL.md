---
name: fabric-adapter
description: Project-specific Microsoft Fabric (Pure Python Notebook / Delta Lake), dbt-duckdb, Power BI PBIP/TMDL, and Sydney Weather + TfNSW domain rules for au-fabric-medallion-mcp. Extends skills/core-data-qa/SKILL.md.
---

# Microsoft Fabric & Sydney Domain Adapter Skill

> **Prerequisite**: Always load and enforce `skills/core-data-qa/SKILL.md` first. This file adds Microsoft Fabric, Power BI, and Sydney domain-specific rules.

## 1. Local-First FinOps & Fabric `dbt-duckdb` / Delta Conventions (see `ADR-003`)
- **Local-First Development & State Ownership**: Develop and validate 95% of transformation logic locally on Python 3.12 using **`dbt-duckdb` + `deltalake`** (`requirements-dev.txt` + pinned `constraints-dev.txt`) and `pytest` before running thin **Microsoft Fabric Pure Python Notebooks** (2 vCores / 16 GB default single-node compute). **Delta Lake tables are the system of record; DuckDB is disposable compute rebuilt from Bronze on each run** — no transformation or SCD2 history may depend on DuckDB file state surviving across runs.
- **DuckDB UTC Session Pinning**: Always pin `settings: {TimeZone: UTC}` in `transform/profiles.yml` so `CAST(TIMESTAMPTZ AS DATE)` and `EXTRACT(hour ...)` produce identical results across Sydney Windows workstations, UTC Linux CI, and Fabric notebooks.
- **Delta Lake Storage, Idempotency & Direct Lake Rules (`deltalake`)**:
  - **Business Silver & Gold tables**: Persist via `deltalake.DeltaTable.merge(...)` on composite non-null UTC business keys. Deduplicate within each incoming `_batch_id` in SQL (`ROW_NUMBER() OVER (PARTITION BY _batch_id, <keys> ORDER BY _ingestion_ts_utc DESC)`) before executing `MERGE` (routing batch duplicates to `silver_quarantine`), AND assert key uniqueness on the Delta table *after* `MERGE` (`deltalake` inserts duplicate source rows without error into an empty target).
  - **Quarantine & Audit tables (`silver_quarantine`, `audit_pipeline_runs`)**: NEVER use business-key `MERGE` (SQL `NULL = NULL` is false, causing NULL-key rows to duplicate on every replay). Persist via atomic per-batch replace — `write_deltalake(..., mode="overwrite", predicate="source_table = '<src>' AND _batch_id = '<batch_id>'")` — or a guaranteed non-null surrogate key.
  - **Direct Lake Timestamp & Protocol Guardrail**: Every timestamp column written to Delta MUST be **`TIMESTAMPTZ`** (UTC instant). NEVER write a DuckDB naive `TIMESTAMP` (e.g., from `ts_utc AT TIME ZONE 'Australia/Sydney'` or `CAST(current_timestamp AS TIMESTAMP)`) to Delta — `deltalake` writes it as `timestamp_ntz`, bumping protocol to reader `3` / writer `7` (`timestampNtz`), which is unsupported by Power BI Direct Lake and SQL analytics endpoints. Use `date_key` / `hour` / commute-band keys or `VARCHAR` (`event_ts_sydney`) for Sydney reporting, and assert `dt.protocol().min_reader_version == 1` and zero `timestamp_ntz` columns in tests.
  - **Per-Batch Reconciliation**: Enforce `bronze_batch_rows == rows_offered_to_merge + rows_quarantined` per `_batch_id` plus `distinct_accepted_keys == silver_rows` (accommodating legitimate cross-batch key re-deliveries such as Open-Meteo `past_days=2`).
  - **Non-Deprecated APIs & File Hygiene**: Use `con.execute(...).to_arrow_table()` (DuckDB) and `DeltaTable.to_pyarrow_table(engine="datafusion")` (`deltalake >= 1.7`), backed by `tests/test_transform_smoke.py`. Run periodic `optimize.compact()` to keep active Parquet file counts below Direct Lake's 1,000-file guardrail, and `vacuum(retention_hours=..., dry_run=False)` with an explicit retention window to delete superseded files and reclaim storage (`vacuum()` defaults to a dry run).
- **Notebook Portability**: Keep all SQL models in `transform/` and orchestration/contracts in `src/` so `fabric/workspace/*.Notebook/` wrappers remain thin and Git-diffable.

---

## 2. Project-Specific Merge Keys & Quarantine Rules

### 2.1 Open-Meteo Sydney Weather (`silver_weather_hourly`)
- **Merge Key**: `(corridor_code, event_ts_utc)`
- **Quarantine Rules** (verified via `--inject-anomalies` in CI):
  1. `WEATHER_NULL_KEY`: `corridor_code` IS NULL OR `event_ts_utc` IS NULL.
  2. `TEMP_OUT_OF_BOUNDS`: `temperature_2m` outside `[-15.0, 55.0]` °C.
  3. `HUMIDITY_OUT_OF_BOUNDS`: `relative_humidity_2m` outside `[0.0, 100.0]` %.
  4. `NEGATIVE_PRECIPITATION`: `precipitation` less than `0.0`.
  5. `WEATHER_DUPLICATE_IN_BATCH`: Duplicate merge key within the same `_batch_id`.

### 2.2 TfNSW Sydney Trains GTFS-R v2 (`silver_train_delays`)
- **Auth**: `Authorization: apikey <TFNSW_API_KEY>` (strictly via env/GitHub Secrets).
- **Merge Key**: `(trip_id, stop_id, snapshot_ts_utc)`
- **Quarantine Rules** (real-world dirty Protobuf feed):
  1. `TRAIN_NULL_KEY`: `trip_id`, `stop_id`, or `snapshot_ts_utc` IS NULL.
  2. `UNMATCHED_STOP_ID`: `stop_id` missing from `raw_tfnsw_static_stops` (referential integrity failure).
  3. `DELAY_OUT_OF_BOUNDS`: `arrival_delay_seconds` outside `[-1800, 21600]` (more than 30 min early or 6 hours late).
  4. `PROTOBUF_DECODE_PARTIAL`: Missing required `TripUpdate` or `StopTimeUpdate` fields.
  5. `TRAIN_DUPLICATE_IN_BATCH`: Duplicate merge key within the same `_batch_id`.

### 2.3 TfNSW Live Traffic Hazards (`silver_traffic_hazards`)
- **Merge Key**: `(hazard_id, last_updated_ts_utc)`
- **Quarantine Rules**:
  1. `HAZARD_NULL_KEY`: `hazard_id` or `last_updated_ts_utc` IS NULL.
  2. `INVALID_SYDNEY_COORDS`: `latitude` outside `[-34.5, -33.3]` OR `longitude` outside `[150.3, 151.6]` (Greater Sydney bounding box) or NULL.
  3. `HAZARD_DUPLICATE_IN_BATCH`: Duplicate merge key within the same `_batch_id`.

---

## 3. Gold Layer & Power BI Semantic Model (TMDL / DAX) Standards
- **Conformed Dimensions**:
  - `dim_date`: Must include **Australian Financial Year** (`FY` July–June, e.g., `FY2026`), NSW Public Holiday flag, and Southern Hemisphere seasons.
  - `dim_time_hour`: Must classify Sydney commute bands (`AM_PEAK` 07:00–09:30, `PM_PEAK` 16:30–19:00, `OFF_PEAK`) based on `Australia/Sydney` local time.
  - `dim_station_scd2`: Track changes in `stop_name`, `route_line`, `corridor_code`, `lat`, `lon` via a deterministic window-function `dbt` model (`LAG` / `LEAD` over `snapshot_ts_utc`, `TIMESTAMPTZ` validity columns; no `dbt snapshot`).
- **TMDL & DAX Discipline**:
  - Store Power BI semantic model and report definitions under `fabric/workspace/` in clean PBIP / TMDL / PBIR format for Git diff readability and AI-assisted review.
  - Use explicit DAX measures (never implicit aggregations); format percentages and delay minutes consistently; document formulas in `docs/DATA_DICTIONARY.md`.

---

## 4. Fabric & Power BI Lessons Learned (Auto-Evolving Section)
*(Append Fabric/dbt-duckdb/Delta/TMDL-specific guardrails here after each phase based on `docs/LESSONS_LEARNED.md`.)*
- `[Baseline]` Always cast TfNSW Protobuf epoch timestamps (`int64`) explicitly to UTC `TIMESTAMPTZ` before deriving `Australia/Sydney` local columns, and cast SQL numeric literals explicitly to `DOUBLE` when aligning with Parquet `float64` schemas.
