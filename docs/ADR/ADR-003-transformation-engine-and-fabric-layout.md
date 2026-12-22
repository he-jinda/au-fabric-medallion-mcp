# ADR-003: Transformation Engine (`dbt-duckdb` + `deltalake`) & Microsoft Fabric / Power BI Repository Layout

- **Status**: Accepted — *2026-12-21 by the Project Lead, after cross-model review rounds R2, R2b and R2c (`AGENTS.md` §5) and a passing committed smoke suite (§5). Microsoft Fabric / Power BI validation is deferred to Phase 3–4.*
- **Date**: 2026-12-21
- **Deciders**: Project Lead (`au-fabric-medallion-mcp`) — engine pivot confirmed on 2026-12-21 (supersedes unmerged PySpark v1 draft on `docs/t7-adr-003-engine-layout` @ `5b54244`)
- **Related Docs**: `docs/PLAN.md`, `docs/BENCHMARK.md`, `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md`, `skills/project-sydney-fabric/SKILL.md`

---

## 1. Context

Before opening Phase 2 (Medallion Silver/Quarantine/Gold + Gemini vs. Claude A/B Benchmark), three architectural decisions must be fixed so both benchmark arms and downstream Microsoft Fabric / Power BI work share a single contract:

1. **Transformation engine**: `docs/PLAN.md` originally left Silver/Gold open as "DuckDB / PySpark". Total 60-day Bronze volume is ~`300–450 MB` (`ADR-002` §3) — well within single-node memory. Meanwhile, the portfolio's primary target audience is **Australian (Sydney) Data Analyst, BI Developer (Power BI / Microsoft Fabric), and Analytics Engineering** hiring managers, where SQL-first modelling (`dbt`), Star Schema design, Data Quality Quarantine, Fabric FinOps, and Power BI PBIP/TMDL/DAX carry the highest signal.
2. **Local-first FinOps & low local-vs-CI friction**: Local development runs on Windows 11 with Python 3.12 (identical to `.github/workflows/scheduled_ingest.yml`). Introducing PySpark 4.1 + Java 21 + Python 3.13 would force a Docker Dev Container, split Python versions (`3.12` vs `3.13`), and slow local test loops without volume justification.
3. **Fabric & Power BI Git layout**: `PLAN.md` originally listed flat paths (`fabric/notebooks/*.py`, `powerbi/semantic_model/`), which do not match Microsoft Fabric Git integration (`<DisplayName>.Notebook/`) or Power BI Project (`PBIP` + `TMDL` + `PBIR`) folder conventions.

---

## 2. Decisions

### 2.1 Engine: `dbt-duckdb` (SQL-First Medallion) + `deltalake` (ACID Delta Lake)
- **State Ownership**: **Delta Lake tables are the single system of record; the DuckDB database is disposable compute rebuilt from Bronze on each run.** At ~300–450 MB total volume, full rebuilds are fast (the R2 Silver build over 105,888 real Open-Meteo Bronze rows completed in `0.70 s`). Nothing in the pipeline — including SCD Type 2 history — may depend on DuckDB file state surviving across ephemeral CI runners or Microsoft Fabric Python notebook sessions.
- **Transformations (`transform/`)**: All Bronze → Silver / Quarantine → Gold transformations are authored as **SQL-first `dbt` models** executed by **`dbt-duckdb`** with the DuckDB session pinned to `TimeZone: UTC` (§2.3):
  - Staging & validation models tag each record with explicit `rule_failed` values (Zero Silent Drops).
  - Silver models emit clean rows (`WHERE rule_failed IS NULL`); `silver_quarantine` unions all rejected rows across sources (`WHERE rule_failed IS NOT NULL`).
  - **Per-Batch Reconciliation Gate**: Because legitimate cross-batch key re-deliveries exist in real Bronze data (e.g., Open-Meteo `past_days=2` has `192` keys arriving in `>1` batch; Live Traffic Hazards has `78` keys in `>1` batch, both with `0` in-batch duplicates), reconciliation is enforced **per `_batch_id`** (`bronze_batch_rows == rows_offered_to_merge + rows_quarantined`) alongside a table-level check (`distinct_accepted_keys == silver_rows`), never as a naive cross-batch table-count sum.
  - **Gold Star Schema & Deterministic SCD Type 2**: `dim_date` (AU FY July–June), `dim_time_hour` (Sydney Peak/Off-Peak), **`dim_station_scd2` as an ordinary `dbt` model** using deterministic window functions (`MD5` change hash + `LAG` / `LEAD` over `snapshot_ts_utc`, emitting `TIMESTAMPTZ` `valid_from_utc` / `valid_to_utc`, `is_current`, and `station_sk` — no `dbt snapshot`, see §4), 3 Facts, and `vw_rain_vs_train_delay_impact`. Models are tested declaratively (`not_null`, `unique`, `relationships`) and produce an automatic **Lineage DAG** (`dbt docs`).
- **Delta Lake Storage, Idempotency & Direct Lake Interoperability (`deltalake`)**:
  - **Silver & Gold business tables**: Persisted as standard **Delta Lake tables** via `deltalake.DeltaTable.merge()` on composite non-null UTC business keys. Because `deltalake` `MERGE` inserts duplicate source keys without error into an *empty* target table (verified in R2 Check E), in-batch SQL deduplication (`ROW_NUMBER()` by `_batch_id` + business key) is mandatory before `MERGE`, and key uniqueness MUST be asserted on the resulting Delta table after `MERGE`.
  - **Quarantine & Audit tables (`silver_quarantine`, `audit_pipeline_runs`)**: MUST NOT use `DeltaTable.merge()` on business keys. In SQL/Delta, `NULL = NULL` evaluates to false, so any quarantined row with a `NULL` business key duplicates on every replay (verified in R2 Check D: `2 → 3 → 4` rows across 3 replays; `3,569` of `180,388` real TfNSW trains rows have `stop_id IS NULL`). Instead, persist Quarantine and Audit via **atomic per-batch replace** — `write_deltalake(..., mode="overwrite", predicate="source_table = '<src>' AND _batch_id = '<batch_id>'")` (or an equivalent guaranteed non-null surrogate key `(source_table, _batch_id, _raw_payload_hash, row_ordinal, rule_failed)`). Frozen acceptance tests must replay a batch containing a `NULL`-key row twice and assert unchanged quarantine row count.
  - **Direct Lake Timestamp & Protocol Guardrail**: Every timestamp column persisted to Delta MUST be **`TIMESTAMPTZ`** (UTC instant → Delta `timestamp`, protocol reader `1` / writer `2`). Never write a DuckDB naive `TIMESTAMP` (such as the return value of `ts_utc AT TIME ZONE 'Australia/Sydney'` or `CAST(current_timestamp AS TIMESTAMP)`) to Delta: `deltalake 1.7.0` encodes naive timestamps as Delta `timestamp_ntz`, bumping table protocol to **reader `3` / writer `7` (`timestampNtz`)**, which Microsoft's Delta interoperability matrix (updated 2026-12-16) lists as **unsupported by Power BI Direct Lake semantic models and the SQL analytics endpoint**. Sydney-local reporting uses `date_key` / `hour` / commute-band keys joined to `dim_date` and `dim_time_hour`, or an explicit string (`event_ts_sydney` as `VARCHAR`). Frozen acceptance tests MUST assert `dt.protocol().min_reader_version == 1` and zero `timestamp_ntz` columns across all Delta tables.
  - **Small-File Hygiene**: Run periodic `DeltaTable.optimize.compact()` in the orchestration/notebook maintenance step to keep the **active** Parquet file count well below Direct Lake's F2–F32 guardrail (`1,000` files / `1,000` row groups per table; per-batch replace creates one active file per batch). Separately, run `DeltaTable.vacuum(retention_hours=..., dry_run=False)` with an explicit retention window (`vacuum()` defaults to `dry_run=True` and 7-day retention, so a bare call deletes nothing) to remove superseded Parquet files and reclaim storage rather than as the active-file guardrail control. Fabric Python notebooks do not write V-Order (documented performance recommendation only; negligible at ~300–450 MB).
- **Read-Only QA Path (`mcp_server/server.py`)**: Uses **DuckDB** over Delta tables via `DeltaTable.to_pyarrow_table(engine="datafusion")`, which materialises a `pyarrow.Table` in memory (fast and appropriate at ~300–450 MB; lazy `DeltaTable.to_pyarrow_dataset()` with filter push-down or DuckDB `delta_scan()` are available if larger scans are ever needed, with `delta` extension availability in Fabric/CI unverified). Strictly read-only behaviour is enforced **architecturally** — not via DuckDB's file-only `read_only` flag (which does not restrict in-memory connections or `COPY ... TO`): `mcp_server/server.py` exposes only fixed, parameterised inspection tools (no free-form SQL tool) and imports no Delta write functions.
- **Why `dbt-duckdb` + `deltalake` over PySpark for v1**:
  1. **FinOps fit for ~300–450 MB**: Microsoft Fabric **Pure Python Notebooks** default to a single-node **2 vCores / 16 GB RAM** kernel (Python 3.12 default) with documented cost-saving benefits over multi-node Spark pools (actual CU consumption will be measured in Phase 3 rather than assumed). Documented caveat: session startup can take up to **3 minutes** when not hitting the live pool.
  2. **Low local-vs-CI friction**: Runs natively on Windows Python 3.12 and GitHub Actions `ubuntu-latest` Python 3.12 with pinned constraints (`constraints-dev.txt`) — no Docker, no JVM/Java 21, and no split Python version. On Fabric Pure Python Notebooks, `Environment` integration is unavailable and Fabric pre-installs its own `duckdb`/`deltalake` versions; Phase 3 will record the Fabric pre-installed versions and pin dependencies inline via `%pip install -r requirements-dev.txt -c constraints-dev.txt` as needed.
  3. **Hiring-manager alignment**: Showcases clean, readable SQL, `dbt` testing/lineage, deterministic window-function SCD2, Delta Lake ACID writes with Direct Lake protocol discipline, and Power BI PBIP/TMDL — the exact day-to-day stack for BI Developers and Analytics Engineers in Sydney.

### 2.2 Dependency Management (`requirements-dev.txt` & `constraints-dev.txt`)
- Keep `requirements.txt` lean and unchanged for the 59-slot/day `scheduled_ingest.yml` runner.
- Add **`requirements-dev.txt`** paired with **`constraints-dev.txt`** (pinning the full verified 69-package Python 3.12 environment) for local Phase 2–4 transformations, linting, CI, and both A/B benchmark arms:
  - `-r requirements.txt`
  - `-c constraints-dev.txt`
  - `dbt-duckdb>=1.12.0,<2.0.0` (pinned in `constraints-dev.txt`: `dbt-duckdb==1.12.0`, `dbt-core==1.10.8`, `dbt-adapters==1.16.3`, `duckdb==1.5.6`)
  - `deltalake>=1.7.0,<2.0.0` (pinned: `deltalake==1.7.0`, `pyarrow==19.0.1`, Rust `delta-rs` native wheels)
  - `ruff>=0.17.0,<1.0.0` (pinned: `ruff==0.17.8`)
- Single Python version across the whole repository: **Python 3.12**.

### 2.3 Repository Layout for Microsoft Fabric Git Integration & Power BI PBIP
A Fabric workspace connects to a single Git folder. Place all Fabric-deployable items under **`fabric/workspace/`** while keeping reusable Python orchestration/contracts in `src/` and the SQL-first `dbt` project in `transform/` (distinct roles: `src/transform/` holds Python Delta writers; `transform/` holds `dbt` SQL models and tests):

```text
au-fabric-medallion-mcp/
├── src/
│   ├── ingestion/                                # Bronze API extractors (unchanged)
│   ├── quality/
│   │   └── contracts.py                          # Single source of truth: rules, bounds, merge keys, centroids
│   └── transform/
│       └── silver_delta_writer.py                # Thin Python orchestration + deltalake ACID writer
├── transform/                                    # dbt-duckdb project (SQL-first Medallion)
│   ├── dbt_project.yml
│   ├── profiles.yml                              # Local & Fabric targets with settings: {TimeZone: UTC}
│   ├── models/
│   │   ├── staging/
│   │   ├── silver/
│   │   └── gold/                                 # Includes deterministic window-function dim_station_scd2.sql
│   └── tests/                                    # Singular per-batch reconciliation & domain tests
├── fabric/
│   └── workspace/                                # Single folder connected to Fabric Git / fabric-cicd
│       ├── 01_bronze_to_gold_dbt.Notebook/
│       │   ├── .platform
│       │   └── notebook-content.py               # Thin Fabric Pure Python Notebook wrapper
│       ├── SydneyTransportWeather.pbip
│       ├── SydneyTransportWeather.SemanticModel/ # definition.pbism + definition/ (TMDL + DAX)
│       └── SydneyTransportWeather.Report/        # definition.pbir (Power BI report pages)
└── mcp_server/
    └── server.py                                 # Strictly read-only FastMCP + DuckDB QA server
```

- **DuckDB Session Time Zone**: `transform/profiles.yml` MUST pin `settings: {TimeZone: UTC}` so implicit casts such as `CAST(TIMESTAMPTZ AS DATE)` and `EXTRACT(hour ...)` behave identically on Sydney Windows workstations (`Australia/Sydney`) and UTC Linux CI / Fabric runners. Acceptance tests must run the DST-boundary fixture under two `TZ` settings.
- **AI + Power BI Synergy**: Storing the Power BI semantic model in plain-text **PBIP / TMDL** allows AI coding agents to author, diff, and cross-model review DAX measures, table relationships, and formatting rules directly in Git.
- **Fabric Git & Deployment Notes (Phase 3–4)**:
  - Fabric `.platform` files carry an auto-generated `logicalId` that must not be manually fabricated; create workspace items (including a default `*.Lakehouse` item for the notebook) in Fabric and sync them down via Fabric Git integration.
  - Direct Lake TMDL carries workspace-specific identifiers; Phase 3–4 deployment will parameterise them via Microsoft's open-source `fabric-cicd` Python library.

### 2.4 Live Verification Gate (Committed `pytest` Smoke Test)
Before marking this ADR `Accepted`, a reproducible **`pytest` smoke suite** (`tests/test_transform_smoke.py`, marked `@pytest.mark.transform` so lean ingestion runs remain unaffected) on Python 3.12 must pass:
1. Co-install `requirements-dev.txt` (with `constraints-dev.txt`) with `pip check` clean and pass all existing `pytest tests/test_pipeline.py` tests.
2. Run `dbt build` with `settings: {TimeZone: UTC}` (staging view + Silver table + Quarantine table + singular per-batch reconciliation test with cross-batch repeated keys).
3. Verify `deltalake` double `DeltaTable.merge()` idempotency (`0` duplicates) using `to_arrow_table()` and `to_pyarrow_table(engine="datafusion")` with **zero deprecation warnings**.
4. Verify `silver_quarantine` atomic per-batch overwrite (`predicate=...`) replayed 3 times with a `NULL` business key produces unchanged row count.
5. Verify Direct Lake protocol guardrail (`min_reader_version == 1`, zero `timestamp_ntz`) passes on `TIMESTAMPTZ`-only tables and catches naive `TIMESTAMP` regressions.
6. Verify deterministic window-function `dim_station_scd2` over multi-capture static stops emits 1 current row per `stop_id`, `TIMESTAMPTZ` validity columns, and byte-identical rebuilds.

---

## 3. Consequences & Trade-Offs

### Positive
- **Sub-second local feedback**: On 105,888 real Open-Meteo Bronze rows (native Windows Python 3.12), `dbt build` completes in `~0.7 s` and `DeltaTable.merge()` in `~107–362 ms` (`< 0.5 s` / `< 20 ms` on a 4-row synthetic fixture).
- **Unified CI**: `.github/workflows/ci_tests.yml` runs `pytest`, `ruff`, `dbt build`, and `deltalake` `MERGE` checks in a single Python 3.12 job — no JVM or container overhead.
- **Honest FinOps story**: Matches compute to actual data scale (~300–450 MB) while producing production-standard Delta Lake tables and Power BI PBIP/TMDL artifacts.

### Trade-Offs & Mitigations
- **Not exercising Apache Spark**: Portfolio does not include PySpark code in v1.
  - *Mitigation*: Documented explicitly as a deliberate volume + FinOps decision; SQL (`dbt`) + Delta Lake concepts transfer directly to Spark/Databricks (`dbt-databricks`) and Fabric Warehouse (`dbt-fabric`).
- **Fabric Python Notebook runtime caveats**: `Environment` integration is unavailable on Fabric Pure Python Notebooks and Fabric pre-installs its own `duckdb` / `deltalake` versions (which may differ from `constraints-dev.txt`).
  - *Mitigation*: Phase 3 validation records the Fabric-side pre-installed versions and installs/pins required packages inline via `%pip install` at notebook start.
- **Two minor API deprecations caught during live smoke test (now covered by `tests/test_transform_smoke.py`)**:
  - Use DuckDB's `to_arrow_table()` (not deprecated `fetch_arrow_table()`) and explicitly cast SQL numeric literals to `DOUBLE` when matching Parquet `float64` schemas.
  - Use `DeltaTable.to_pyarrow_table(engine="datafusion")` (`deltalake 1.7.0` deprecated the legacy `pyarrow` read engine).
- **Restricted Windows sandbox note**: `delta-rs` local atomic file rename can fail with `os error 5` inside restricted OS sandboxes (did not reproduce in standard Windows shells); native Windows PowerShell, Linux CI, and Fabric Python Notebooks succeed cleanly.

---

## 4. Alternatives Considered

| Option | Why Not Chosen for v1 |
| :--- | :--- |
| **`dbt snapshot` for `dim_station_scd2`** | Tested in R2 against the real `raw_tfnsw_static_stops` captures (`3,639` rows = `3` captures × `1,213` stops): (1) passed with `3` "current" rows per `stop_id` because `dbt snapshot` does not enforce `unique_key` across multi-capture Bronze files; (2) stamped `dbt_valid_from` with run wall-clock time in the machine's local naive `TIMESTAMP` (different on every rebuild, breaking determinism, UTC keys, and Direct Lake `timestamp_ntz` rules); (3) stored SCD2 state inside the DuckDB file rather than Delta, which is lost in ephemeral CI/Fabric runs unless re-hydrated; (4) meta-column names (`dbt_valid_from`, `dbt_valid_to`, `dbt_scd_id`) diverge from `PLAN.md` §4.3 (`valid_from_utc`, `valid_to_utc`, `is_current`, `station_sk`). Window-function SQL in a standard dbt model solves all four deterministically. |
| **PySpark 4.1 + `delta-spark` 4.2** (Fabric Runtime 2.0) | Over-engineered for ~300–450 MB; forces Docker + Java 21 + Python 3.13 split and slows local iteration. Revisit if daily volume exceeds single-node scale (>50 GB) or for a Spark-specific portfolio. |
| **`dbt-fabric` (Fabric Warehouse T-SQL)** | Requires live paid Fabric Warehouse capacity for every test run and introduces DuckDB ↔ T-SQL dialect translation macros for local testing. |
| **Polars + `deltalake` (no `dbt`)** | Fast on single node, but loses `dbt` SQL-first modelling, declarative schema/relationship tests, automatic Lineage DAG, and a high-demand Sydney DA/BI/AE skill signal. |
| **Databricks** | Overlaps with Microsoft Fabric as a second Delta Lakehouse platform; blurs v1's focused Fabric + Power BI narrative (can be explored separately post-v1). |

---

## 5. Verification Evidence (Executed 2026-12-21 on Native Windows Python 3.12)

Executed in an isolated virtual environment (`Python 3.12.4`, Windows 11) and independently reproduced against real `origin/data-snapshots` @ `455c880` (`11.2 MB`: `105,888` Open-Meteo, `180,388` Trains, `2,615` Hazards, `3,639` Static Stops rows):
- **Installed versions (`pip check` clean; pinned in `constraints-dev.txt`)**:
  - `dbt-core==1.10.8`, `dbt-duckdb==1.12.0`, `dbt-adapters==1.16.3`, `duckdb==1.5.6`, `deltalake==1.7.0`, `pyarrow==19.0.1`, `ruff==0.17.8`
- **Existing ingestion suite**: `pytest tests/test_pipeline.py -v` → **27 passed** (in both lean `.venv` and combined `requirements-dev.txt` environment).
- **Committed transform smoke suite**: `pytest -m transform tests/test_transform_smoke.py -v` → **6 passed, 0 deprecation warnings** covering `dbt build` (`TimeZone: UTC` + per-batch reconciliation), double `DeltaTable.merge()` idempotency (`to_arrow_table()` + `engine="datafusion"`), NULL-key quarantine atomic batch replay (`predicate=...`), Direct Lake protocol guardrail (`min_reader_version == 1`, zero `timestamp_ntz`), DST-boundary UTC session invariance, and deterministic window-function `dim_station_scd2`.
- **Real-data R2 checks (`origin/data-snapshots` @ `455c880`)**:
  - Real Open-Meteo `MERGE` twice (`105,696` distinct keys from `105,888` Bronze rows): Run 1 `362 ms` (`inserted=105,696`), Run 2 `107 ms` (`inserted=0, updated=105,696`), `0` duplicates, protocol reader `1` / writer `2`.
  - Window-function SCD2 across all 3 real static-stops captures (`3,639` rows): `1,213` rows, `1,213` current, byte-identical on rebuild, `TIMESTAMP WITH TIME ZONE` validity columns.
- **Not yet verified (deferred to Phase 3–4)**: Live Microsoft Fabric Pure Python Notebook execution, actual CU consumption vs. Spark, Fabric pre-installed `duckdb`/`deltalake` versions, Power BI Direct Lake reading a `delta-rs`-written OneLake Delta table, and `fabric-cicd` Direct Lake TMDL parameterisation.
- **Cross-model review gate (`AGENTS.md` §5) — closed 2026-12-21**: authored by Gemini; reviewed by Claude against real `data-snapshots` data in three rounds — R2 (`3` Must fix, `6` Should fix), R2b re-check of the fix commit (`0` Must fix, `3` Should fix) and R2c re-check (`0` / `0`). Every finding was fixed on the branch before acceptance.

---

## 6. Sources (Checked 2026-12-21; Microsoft Learn `updated_at` in brackets)

- `dbt-duckdb` & `dbt-core` Python 3.12 compatibility: PyPI (`dbt-duckdb 1.12.0`, `dbt-core 1.10.8`) and `https://docs.getdbt.com/`
- `deltalake` (`delta-rs`) Python 3.12, `DeltaTable.merge()`, and `write_deltalake(..., predicate=...)`: PyPI (`deltalake 1.7.0`) and `https://delta-io.github.io/delta-rs/`
- Microsoft Fabric Pure Python Notebooks [2026-08-13]: `https://learn.microsoft.com/en-us/fabric/data-engineering/using-python-experience-on-notebook`
- Microsoft Fabric Git integration source code format [2026-07-21]: `https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format`
- Microsoft Fabric Direct Lake overview [2026-12-17]: `https://learn.microsoft.com/en-us/fabric/fundamentals/direct-lake-overview`
- Microsoft Fabric Delta Lake table format interoperability (`TIMESTAMP_NTZ` matrix) [2026-12-16]: `https://learn.microsoft.com/en-us/fabric/fundamentals/delta-lake-interoperability`
- Power BI Projects (PBIP / TMDL / PBIR) [2026-11-23]: `https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview`
- `fabric-cicd`: `https://microsoft.github.io/fabric-cicd/latest/`
