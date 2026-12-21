---
name: fabric-adapter
description: Project-specific Microsoft Fabric (Pure Python Notebook / Delta Lake), dbt-duckdb, Power BI PBIP/TMDL, and Sydney Weather + TfNSW domain rules for au-fabric-medallion-mcp. Extends skills/core-data-qa/SKILL.md.
---

# Microsoft Fabric & Sydney Domain Adapter Skill

> **Prerequisite**: Always load and enforce `skills/core-data-qa/SKILL.md` first. This file adds Microsoft Fabric, Power BI, and Sydney domain-specific rules.

## 1. Local-First FinOps & Fabric `dbt-duckdb` / Delta Conventions (see `ADR-003`)
- **Local-First Development**: Develop and validate 95% of transformation logic locally on Python 3.12 using **`dbt-duckdb` + `deltalake`** and `pytest` before running thin **Microsoft Fabric Pure Python Notebooks** (2 vCores, minimising CU consumption for ~300–450 MB datasets).
- **Delta Lake `MERGE` Pattern (`deltalake`)**:
  - Persist Silver, Quarantine, Audit, and Gold tables as standard Delta Lake tables via `deltalake.DeltaTable.merge(...)` (idempotent upserts directly readable by Power BI Direct Lake).
  - Deduplicate within the incoming batch in SQL (`ROW_NUMBER() OVER (PARTITION BY <keys> ORDER BY _ingestion_ts_utc DESC)`) before executing `MERGE`, routing batch duplicates to `silver_quarantine` rather than failing or silently dropping them.
  - Use `con.execute(...).to_arrow_table()` (DuckDB) and `DeltaTable.to_pyarrow_table(engine="datafusion")` (`deltalake >= 1.7`) to avoid deprecated APIs.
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
  - `dim_station_scd2`: Track changes in `stop_name`, `route_line`, `corridor_code`, `lat`, `lon` via SCD Type 2.
- **TMDL & DAX Discipline**:
  - Store Power BI semantic model and report definitions under `fabric/workspace/` in clean PBIP / TMDL / PBIR format for Git diff readability and AI-assisted review.
  - Use explicit DAX measures (never implicit aggregations); format percentages and delay minutes consistently; document formulas in `docs/DATA_DICTIONARY.md`.

---

## 4. Fabric & Power BI Lessons Learned (Auto-Evolving Section)
*(Append Fabric/PySpark/TMDL-specific guardrails here after each phase based on `docs/LESSONS_LEARNED.md`.)*
- `[Baseline]` Always cast TfNSW Protobuf epoch timestamps (`int64`) explicitly to UTC `TIMESTAMPTZ` before deriving `Australia/Sydney` local columns, and cast SQL numeric literals explicitly to `DOUBLE` when aligning with Parquet `float64` schemas.
