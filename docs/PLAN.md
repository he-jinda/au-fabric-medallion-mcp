# Project Blueprint (v1 Frozen): Sydney Weather & Transport Delay Lakehouse (`au-fabric-medallion-mcp`)

## 1. Objective & Business Question
Build an automated, production-style **Microsoft Fabric & Power BI** data engineering portfolio combining **historical batch weather data** and **near-real-time public transport snapshots** across Greater Sydney to answer:
> *"How do hourly rainfall, wind speed, and severe weather across Sydney corridors correlate with Sydney Trains delays and Live Traffic Hazards during peak commute hours?"*

Core engineering pillars:
1. **Batch + Snapshot Dual Ingestion**: Open-Meteo (3-year historical backfill + daily incremental `past_days=2`) paired with TfNSW GTFS-R v2 Protobuf, Live Traffic GeoJSON (60-day continuous daytime automated capture via GitHub Actions into an isolated `data-snapshots` branch with `.gz` raw replay payloads & run manifests), and weekly Sydney Trains Static GTFS stops.
2. **Medallion + Real-World Quarantine Governance**: Strict Bronze → Silver → Gold separation with `silver_quarantine` handling both synthetic weather anomalies (`--inject-anomalies`) and real-world dirty GTFS-R feeds.
3. **Conformed Star Schema & SCD Type 2**: Unified Gold layer linking Weather, Train Delays, and Traffic Hazards via `dim_date` (Australian Financial Year July–June), `dim_time_hour` (Sydney Peak/Off-Peak), `dim_corridor`, and `dim_station_scd2`.
4. **Local-First FinOps + Reusable Toolkit**: 95% local execution/testing via `dbt-duckdb` + `deltalake` + `pytest` on Python 3.12 before Microsoft Fabric Pure Python Notebook validation (see `ADR-003`); modular extractors, SQL models, and contracts designed for cross-project reuse.
5. **AI-Native Governance & Self-Improvement**: Read-only `FastMCP` QA server, split Skills (`core-data-qa` 80% + `project-sydney-fabric` 20%), Cross-Model Review Gate, AI-reviewable PBIP/TMDL Power BI semantic model, and objective **Gemini vs. Claude Benchmark (`docs/BENCHMARK.md`)**.

---

## 2. Dual Data Source Specifications

### Source A: Open-Meteo API (Sydney Weather — No Auth)
- **Historical Backfill (One-Time Seed)**: `https://archive-api.open-meteo.com/v1/archive` — **3 years** of hourly observations to establish multi-year seasonal & Australian FY baselines (~105k rows across 4 corridors).
- **Daily Incremental**: `https://api.open-meteo.com/v1/forecast` with `past_days=2` (handles revised/late-arriving observations via idempotent `MERGE`).
- **Sydney Corridors**:
  - `SYD_CBD` (`-33.8688, 151.2093`)
  - `SYD_PARRAMATTA` (`-33.8151, 151.0011`)
  - `SYD_HORNSBY` (`-33.7025, 151.0994`)
  - `SYD_CAMPBELLTOWN` (`-34.0650, 150.8142`)
- **Metrics**: `temperature_2m`, `relative_humidity_2m`, `precipitation`, `wind_speed_10m`, `weather_code`.

### Source B: Transport for NSW (TfNSW) Open Data Hub (API Key via Env/Secrets)
- **Auth Header**: `Authorization: apikey <TFNSW_API_KEY>`
- **Endpoints (v1 Frozen)**:
  - **Sydney Trains GTFS-R Trip Updates (v2, Protobuf)**: `https://api.transport.nsw.gov.au/v2/gtfs/realtime/sydneytrains`
  - **Sydney Trains Static GTFS Timetables (v1, ZIP/CSV)**: `https://api.transport.nsw.gov.au/v1/gtfs/schedule/sydneytrains` (refreshed weekly for stop/route lookup, `UNMATCHED_STOP_ID` validation, `dim_station_scd2`, and Haversine corridor mapping per `ADR-002`)
  - **Live Traffic Hazards (v1, GeoJSON)**: `https://api.transport.nsw.gov.au/v1/live/hazards/incident/open`
- **60-Day Continuous Daytime Automated Capture Strategy (see `ADR-002` §2.3)**:
  - GitHub Actions (`scheduled_ingest.yml`) targets **30 Sydney Trains captures daily** (`06:37`, every 30 min `07:07–18:37`, at least hourly `19:07–22:07`, and daily reconciliation at `23:07` AEDT) so peak, midday off-peak (control group), and evening are all sampled. Because GitHub cron delivered only ~67% of a 30-slot schedule (about one run per hour), cron **oversamples at 59 slots/day** and a manifest-driven cadence gate (`src/ingestion/cadence.py`, fail-open) decides per run what is due: Sydney Trains GTFS-R when the last completed capture is `>= 20` min old, Live Traffic Hazards when `>= 45` min old (~hourly); a run with nothing due exits without installing dependencies or committing. Open-Meteo `incremental` **1x daily**; Static GTFS **1x weekly** (Sunday).
  - Compressed **Parquet** snapshots, gzipped raw TfNSW payloads (`_raw_payloads/*.gz` for lossless Bronze replay), and JSON run manifests (`_manifests/*.json` covering `SUCCESS`, `EMPTY`, and `FAILED`) are committed exclusively to the isolated **`data-snapshots`** branch.
  - Daily freshness monitoring (`snapshot_healthcheck.yml`) verifies `data-snapshots` received commits within 24 hours, flags `FAILED` manifests, fails when the daily weather or weekly static GTFS capture is overdue, and reports capture completeness (completed captures vs capture targets).
- **v2 Extensibility**: `src/ingestion/base_extractor.py` abstracts HTTP retry, rate-limiting, raw archiving, run manifests, and audit metadata injection so **TfNSW Service Alerts (v2, Protobuf)** and **AEMO** market feeds can be added in v2 without altering downstream v1 contracts.

---

## 3. Repository Structure
```text
au-fabric-medallion-mcp/
├── .github/workflows/
│   ├── scheduled_ingest.yml          # 59 cron slots/day, gated: Trains ~30 min, Hazards ~hourly + daily Weather + weekly Static GTFS -> data-snapshots
│   ├── snapshot_healthcheck.yml      # Daily freshness, manifest failure & capture-completeness check
│   └── ci_tests.yml                  # Pytest + Data Contract validation on PR/push
├── data/                             # Local gitignored working directory (.gitkeep tracked)
│   ├── bronze/
│   └── lakehouse/                    # Silver and Gold Delta tables, created by the writers
├── docs/
│   ├── ADR/                          # Architecture Decision Records (ADR-001, ADR-002, ...)
│   ├── assets/                       # Mermaid diagrams, Power BI screenshots, Quarantine proof
│   ├── PLAN.md                       # This frozen v1 blueprint
│   ├── DEVLOG.md                     # English STAR-method engineering log (gitignored)
│   ├── DATA_DICTIONARY.md            # Gold schema, grain, relationships & DAX formulas
│   ├── BENCHMARK.md                  # Gemini vs. Claude A/B scorecard
│   ├── LESSONS_LEARNED.md            # Error -> Root Cause -> Fix knowledge base (gitignored)
│   └── LEARNING_GUIDE.md             # Private Traditional Chinese handbook (gitignored)
├── fabric/
│   └── workspace/                    # Single Git-integrated Fabric workspace folder (see ADR-003)
│       ├── 01_bronze_to_gold_dbt.Notebook/
│       │   ├── .platform
│       │   └── notebook-content.py   # Thin Fabric Pure Python Notebook wrapper
│       ├── SydneyTransportWeather.pbip
│       ├── SydneyTransportWeather.SemanticModel/  # TMDL tables, relationships & DAX measures
│       └── SydneyTransportWeather.Report/         # PBIR report pages
├── mcp_server/
│   ├── server.py                     # Read-only FastMCP server with fixed tools
│   ├── checks.py                     # The checks behind the tools (DuckDB, locked)
│   └── README.md
├── skills/
│   ├── core-data-qa/SKILL.md         # 80% platform-agnostic data engineering SOP
│   ├── project-sydney-fabric/SKILL.md  # 20% Microsoft Fabric & Power BI SOP
│   └── phase-review/SKILL.md         # End-of-phase health check and cross-model review
├── src/                              # Reusable Python engineering toolkit
│   ├── ingestion/
│   │   ├── base_extractor.py
│   │   ├── cadence.py                # Manifest-driven capture cadence gate (20-min trains, hourly hazards)
│   │   ├── open_meteo_extractor.py
│   │   ├── tfnsw_trains_extractor.py
│   │   ├── tfnsw_hazards_extractor.py
│   │   └── tfnsw_static_stops_extractor.py
│   ├── quality/
│   │   ├── contracts.py              # Validation rules, bounds, merge keys & entry-point signatures
│   │   └── gold_contracts.py         # Gold tables, keys, limits & NSW public holidays
│   └── transform/
│       ├── bronze_batches.py         # Finds Bronze batches from files and run manifests
│       ├── dbt_runner.py             # Runs the dbt project in a throwaway DuckDB file
│       ├── delta_tables.py           # Delta helpers shared by both writers
│       ├── gold_delta_writer.py      # Gold: input checks, dbt run, MERGE & stored-row checks
│       ├── silver_delta_writer.py    # Thin dbt + deltalake ACID writer orchestration
│       └── weather_anomalies.py      # Synthetic anomaly batch (--inject-anomalies)
├── transform/                        # dbt-duckdb SQL-first Medallion project (see ADR-003)
│   ├── dbt_project.yml
│   ├── profiles.yml                  # Local target pinned to TimeZone: UTC; Fabric follows
│   ├── models/{staging,silver,gold}/ # Includes window-function dim_station_scd2.sql
│   └── tests/                        # Bronze == Silver + Quarantine, and Silver == Gold tests
├── templates/                        # Reusable scaffolds (dim_date AU FY, audit writer, prompts)
├── tests/                            # Ingestion, contract, transform smoke & Silver acceptance & Gold tests + real-data fixture
├── .env.example
├── .gitignore
├── AGENTS.md
├── CLAUDE.md                         # Claude Code entry file (@AGENTS.md + local handover)
├── GEMINI.md                         # Antigravity / Gemini entry file (@./AGENTS.md)
├── LICENSE                           # MIT (code only; third-party data licences are in README.md)
├── README.md
├── .mcp.json                         # Offers the MCP server to Claude Code
├── requirements.txt                  # Lean ingestion-only dependencies (scheduled_ingest.yml)
├── requirements-dev.txt              # dbt-duckdb, deltalake, ruff for Phase 2-4 & CI
├── requirements-mcp.txt              # fastmcp, deltalake for the read-only MCP server
└── constraints-dev.txt               # Pinned verified Python 3.12 package set for CI & benchmark arms
```

---

## 4. Medallion Architecture & Governance Rules

### 4.1 Bronze Layer (Append-Only Raw Storage)
- **Tables**: `raw_open_meteo_hourly`, `raw_tfnsw_train_trip_updates`, `raw_tfnsw_traffic_hazards`, `raw_tfnsw_static_stops`.
- **Partitioning**: `ingestion_date=YYYY-MM-DD`.
- **Mandatory Audit Columns**: `_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`.

### 4.2 Silver Layer (`silver_weather_hourly`, `silver_train_delays`, `silver_traffic_hazards`, `silver_quarantine`, `audit_pipeline_runs`)
- **Timezone Handling**: All primary keys and audit timestamps in UTC (`*_utc`); preserve `event_ts_sydney` (`Australia/Sydney`) for reporting to handle AEDT/AEST DST overlaps cleanly.
- **Idempotent `MERGE` Keys**:
  - Weather: `(corridor_code, event_ts_utc)`
  - Train Delays: `(trip_id, stop_id, snapshot_ts_utc)`
  - Traffic Hazards: `(hazard_id, last_updated_ts_utc)`
- **Quarantine Routing (Zero Silent Drops)**:
  - **Weather**: Out-of-bounds temperature `[-15.0, 55.0]` °C, humidity `[0, 100]` %, negative precipitation, NULL keys, or batch duplicates (validated via `--inject-anomalies` in CI).
  - **TfNSW Trains**: Trip updates without a stop list (`TRAIN_NO_STOP_TIME_UPDATE`), NULL keys, `stop_id` unmatched against `raw_tfnsw_static_stops`, `arrival_delay_seconds` outside `[-1800, 21600]`, partial Protobuf decode, or batch duplicates.
  - **TfNSW Hazards**: NULL keys, coordinates outside Greater Sydney bounding box (`lat [-34.5, -33.3]`, `lon [150.3, 151.6]`), or batch duplicates.

### 4.3 Gold Layer (Conformed Star Schema + SCD Type 2)
- **Conformed Dimensions**:
  - `dim_date`: Calendar dimension with Australian Financial Year (July–June), NSW Public Holiday flag, and Southern Hemisphere seasons.
  - `dim_time_hour`: Sydney Commute Bands (`AM_PEAK` 07:00–09:30, `PM_PEAK` 16:30–19:00, `OFF_PEAK`).
  - `dim_corridor`: the four weather corridors and `OUTSIDE_SYD_CORRIDORS`, with a report name. One filter reaches weather and hazards directly, and trains and the analytical view through their station.
  - `dim_station_scd2`: Deterministic window-function `dbt` model over `snapshot_ts_utc` (`station_sk`, `stop_id`, `stop_name`, `station_id`, `route_line`, `corridor_code`, `lat`, `lon`, `is_sydney_trains_tline`, `distance_to_corridor_km`, `valid_from_utc`, `valid_to_utc`, `is_current`; UTC `TIMESTAMPTZ`).
- **Fact Tables**:
  - `fact_weather_hourly` (grain: corridor × hour)
  - `fact_train_delays` (grain: trip × service_date × stop — rules for the delay, cancelled and skipped stops in `ADR-002` §2.3, with `latest_observed_delay_seconds` and `is_delayed_gt_5min` flag)
  - `fact_traffic_hazards` (grain: hazard event × hour)
- **Analytical View**: `vw_rain_vs_train_delay_impact` joining Weather and Train Delays on corridor and UTC hour. Stored as a Delta table, because Direct Lake reads tables only.
- **Rules**: corridors, the hour of rain, the latest delay, cancelled stops and which trains count are in `ADR-002` §2.2–2.3; columns, keys and limits are in `src/quality/gold_contracts.py`. Two more:
  - *Line*: a train's line comes from its `route_id`. The station's `route_line` is only the first line at a platform, and differs from the train's line for 46% of `T1`–`T9` rows.
  - *Station version*: trains seen before the first static GTFS capture use the first known version of their station.

---

## 5. Phased Implementation Roadmap (v1)
- **Phase 1 (Ingestion & 60-Day Snapshot Activation) — done, capture runs until ~2027-02-16**:
  - Initialise docs skeletons, `.env.example`, and reusable `base_extractor.py`.
  - Build Open-Meteo (3-year backfill + daily incremental) & TfNSW (GTFS-R v2 Protobuf, Hazards GeoJSON & Static GTFS stops) extractors.
  - Deploy `scheduled_ingest.yml` targeting the `data-snapshots` branch immediately so 60-day data accumulation runs in the background.
- **Phase 2 (Medallion, Quarantine & AI A/B Benchmark) — done**:
  - Done: `ADR-003` (`dbt-duckdb` + `deltalake`), `src/quality/contracts.py`, Bronze → Silver / Quarantine / Audit, the frozen acceptance suite, the **Gemini vs. Claude** benchmark (`docs/BENCHMARK.md`), and the Gold star schema with `dim_station_scd2`.
  - End-of-phase check: with nine weeks of copied captures (4.4 million train rows), Silver took 80–86 s with up to 6.4 GB of memory, and Gold 59 s with 2.7 GB, on a 20-thread workstation. The Fabric default of 2 vCores and 16 GB is not tested yet.
  - Until about 30 days are captured, treat rain-versus-delay results as a pipeline check, not a finding.
- **Phase 3 (Read-Only MCP, CI/CD & Fabric Validation)**:
  - Done: read-only `FastMCP` + DuckDB server (`check_row_counts`, `check_capture_gaps`, `inspect_quarantine`, `validate_schema_drift`, `summarize_rain_vs_delays`, `summarize_delays`).
  - Start the 60-day Fabric trial only when the notebook and the report are ready to run, because the capacity and its items stop working when the trial ends. Check account eligibility first, and keep all evidence (definitions, screenshots, run times) in Git.
  - Add a maintenance step (`optimize.compact()`, `vacuum()` with an explicit retention): each full rebuild rewrites the tables, so storage grows with every run.
  - `ci_tests.yml` already runs `pytest`, `ruff` and, through the tests, `dbt build`; validate thin Fabric Pure Python Notebook + OneLake Delta Tables on Microsoft Fabric.
- **Phase 4 (Power BI PBIP/TMDL, Data Dictionary & Portfolio Polish)**:
  - Draft the model and report locally in Power BI Desktop first. Candidate tool for the semantic model: Microsoft's local Power BI Modeling MCP server (generally available), used only on the PBIP files in Git; it cannot edit report pages, which are PBIR files.
  - Compare the three rain bands and give no single rainy-versus-dry figure: moving the limit from 0.1 to 1.0 mm reversed the result in the first days of data. Decide about wind after 30 days of captures; one corridor-hour had 30 km/h or more by 2026-12-25.
  - Show the number of rainy hours next to every rain figure: trains in the same hour share the same weather, so thousands of rows can stand for a few hours.
  - Done locally: Power BI PBIP/TMDL semantic model + explicit DAX measures (delay and on-time share by rain band and by line) + interactive report under `fabric/workspace/`.
  - Known limits for the data dictionary: a train that the feed still shows after midnight counts on two service dates (332 of 213,388 rows by 2026-12-25, with the same arrival time); 873 of 192,277 rows in the on-time rate have a delay published more than an hour after arrival; nine long-term roadworks make up 73% of the hazard hours.
  - Complete `docs/DATA_DICTIONARY.md`, capture visual evidence (Power BI screenshots, `dbt` Lineage DAG, Quarantine proof) into `docs/assets/`, finalise executive `README.md`, and extract reusable modules into `templates/`.
