# ADR-003: Transformation Engine (`dbt-duckdb` + `deltalake`) & Microsoft Fabric / Power BI Repository Layout

- **Status**: Proposed — *live Windows Python 3.12 smoke test PASSED (§5); pending cross-model review (`AGENTS.md` §5.6) before marking `Accepted`.*
- **Date**: 2026-12-21
- **Deciders**: Project Lead (`au-fabric-medallion-mcp`) — engine pivot confirmed on 2026-12-21 (supersedes unmerged PySpark v1 draft on `docs/t7-adr-003-engine-layout` @ `5b54244`)
- **Related Docs**: `docs/PLAN.md`, `docs/BENCHMARK.md`, `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md`, `skills/fabric-adapter/SKILL.md`

---

## 1. Context

Before opening Phase 2 (Medallion Silver/Quarantine/Gold + Gemini vs. Claude A/B Benchmark), three architectural decisions must be fixed so both benchmark arms and downstream Microsoft Fabric / Power BI work share a single contract:

1. **Transformation engine**: `docs/PLAN.md` originally left Silver/Gold open as "DuckDB / PySpark". Total 60-day Bronze volume is ~`300–450 MB` (`ADR-002` §3) — well within single-node memory. Meanwhile, the portfolio's primary target audience is **Australian (Sydney) Data Analyst, BI Developer (Power BI / Microsoft Fabric), and Analytics Engineering** hiring managers, where SQL-first modelling (`dbt`), Star Schema design, Data Quality Quarantine, Fabric FinOps, and Power BI PBIP/TMDL/DAX carry the highest signal.
2. **Local-first FinOps & zero runtime drift**: Local development runs on Windows 11 with Python 3.12 (identical to `.github/workflows/scheduled_ingest.yml`). Introducing PySpark 4.1 + Java 21 + Python 3.13 would force a Docker Dev Container, split Python versions (`3.12` vs `3.13`), and slow local test loops without volume justification.
3. **Fabric & Power BI Git layout**: `PLAN.md` originally listed flat paths (`fabric/notebooks/*.py`, `powerbi/semantic_model/`), which do not match Microsoft Fabric Git integration (`<DisplayName>.Notebook/`) or Power BI Project (`PBIP` + `TMDL` + `PBIR`) folder conventions.

---

## 2. Decisions

### 2.1 Engine: `dbt-duckdb` (SQL-First Medallion) + `deltalake` (ACID Delta `MERGE`)
- **Transformations (`transform/`)**: All Bronze → Silver / Quarantine → Gold transformations are authored as **SQL-first `dbt` models** executed by **`dbt-duckdb`**:
  - Staging & validation models tag each record with explicit `rule_failed` values (Zero Silent Drops).
  - Silver models emit clean rows (`WHERE rule_failed IS NULL`); `silver_quarantine` unions all rejected rows across sources (`WHERE rule_failed IS NOT NULL`); a `dbt` singular test enforces `Bronze Count == Silver Accepted + Quarantine` as a blocking gate.
  - Gold Star Schema (`dim_date` AU FY July–June, `dim_time_hour` Sydney Peak/Off-Peak, `dim_station_scd2` via `dbt snapshot`, 3 Facts, `vw_rain_vs_train_delay_impact`) is tested declaratively (`not_null`, `unique`, `relationships`) and produces an automatic **Lineage DAG** (`dbt docs`).
- **Delta Lake Storage & Idempotent `MERGE`**: Cleaned Silver, Quarantine, Audit, and Gold tables are persisted as standard **Delta Lake tables** via **`deltalake` (`delta-rs`)** (`DeltaTable.merge()`), guaranteeing ACID idempotent upserts on composite business keys and native **Power BI Direct Lake** compatibility in Microsoft Fabric Lakehouse.
- **Read-Only QA (`mcp_server/server.py`)**: Uses **DuckDB** in strictly read-only mode over the Delta tables (via zero-copy PyArrow `DeltaTable.to_pyarrow_table(engine="datafusion")`) so QA checks and transformations share one SQL dialect.
- **Why `dbt-duckdb` + `deltalake` over PySpark for v1**:
  1. **FinOps fit for ~300–450 MB**: Microsoft Fabric **Pure Python Notebooks** run on 2 vCores with near-instant startup and ~70–80% lower CU cost than Spark pools, while writing identical OneLake Delta tables for Power BI Direct Lake.
  2. **Zero environment friction**: Runs natively on Windows Python 3.12 and GitHub Actions `ubuntu-latest` Python 3.12 — no Docker, no JVM/Java 21, and no split Python version between ingestion and transformation.
  3. **Hiring-manager alignment**: Showcases clean, readable SQL, `dbt` testing/lineage/snapshots, Delta Lake ACID `MERGE`, and Power BI PBIP/TMDL — the exact day-to-day stack for BI Developers and Analytics Engineers in Sydney.

### 2.2 Dependency Management (`requirements-dev.txt`)
- Keep `requirements.txt` lean and unchanged for the 59-slot/day `scheduled_ingest.yml` runner.
- Add **`requirements-dev.txt`** for local Phase 2–4 transformations, linting, and CI:
  - `-r requirements.txt`
  - `dbt-duckdb>=1.12.0,<2.0.0` (verified with `dbt-core==1.10.8`, `duckdb==1.5.6`)
  - `deltalake>=1.7.0,<2.0.0` (verified with `deltalake==1.7.0`, Rust `delta-rs` native wheels)
  - `ruff>=0.17.0,<1.0.0` (verified with `ruff==0.17.8`)
- Single Python version across the whole repository: **Python 3.12**.

### 2.3 Repository Layout for Microsoft Fabric Git Integration & Power BI PBIP
A Fabric workspace connects to a single Git folder. Place all Fabric-deployable items under **`fabric/workspace/`** while keeping reusable contracts, `dbt` SQL models, and tests outside notebooks:

```text
au-fabric-medallion-mcp/
├── src/
│   ├── ingestion/                                # Bronze API extractors (unchanged)
│   ├── quality/
│   │   └── contracts.py                          # Single source of truth: rules, bounds, merge keys, centroids
│   └── transform/                                # Thin Python orchestration + deltalake MERGE writer
├── transform/                                    # dbt-duckdb project (SQL-first Medallion)
│   ├── dbt_project.yml
│   ├── profiles.yml                              # Local & Fabric Python Notebook targets
│   ├── models/
│   │   ├── staging/
│   │   ├── silver/
│   │   └── gold/
│   ├── snapshots/                                # dim_station_scd2.sql (SCD Type 2)
│   └── tests/                                    # Singular reconciliation & domain tests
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

- **AI + Power BI Synergy**: Storing the Power BI semantic model in plain-text **PBIP / TMDL** allows AI coding agents to author, diff, and cross-model review DAX measures, table relationships, and formatting rules directly in Git.
- **Deployment Option (Phase 3)**: Either Fabric Git integration pointed at `fabric/workspace/` or Microsoft's open-source `fabric-cicd` Python library.

### 2.4 Live Verification Gate (Smoke Test Definition)
Before marking this ADR `Accepted`, a live end-to-end smoke test on Python 3.12 must pass:
1. Co-install `requirements.txt` + `dbt-duckdb` + `deltalake` + `ruff` with zero dependency conflicts and pass all existing `pytest tests/test_pipeline.py` tests.
2. Run `dbt build` (view + Silver table + Quarantine table + singular `Bronze == Silver + Quarantine` reconciliation test).
3. Persist to a Delta table via `write_deltalake`, execute **two identical `DeltaTable.merge()` runs** confirming idempotency (`0` duplicates), and query the resulting Delta table read-only via DuckDB.

---

## 3. Consequences & Trade-Offs

### Positive
- **Sub-second local feedback**: `dbt build` completes in `< 0.5 s` and `DeltaTable.merge()` in `< 20 ms` on native Windows Python 3.12.
- **Unified CI**: `.github/workflows/ci_tests.yml` runs `pytest`, `ruff`, `dbt build`, and `deltalake` `MERGE` checks in a single Python 3.12 job — no JVM or container overhead.
- **Honest FinOps story**: Matches compute to actual data scale (~300–450 MB) while producing production-standard Delta Lake tables and Power BI PBIP/TMDL artifacts.

### Trade-Offs & Mitigations
- **Not exercising Apache Spark**: Portfolio does not include PySpark code in v1.
  - *Mitigation*: Documented explicitly as a deliberate volume + FinOps decision; SQL (`dbt`) + Delta Lake concepts transfer directly to Spark/Databricks (`dbt-databricks`) and Fabric Warehouse (`dbt-fabric`).
- **Two minor API deprecations caught during live smoke test**:
  - Use DuckDB's `to_arrow_table()` (not deprecated `fetch_arrow_table()`) and explicitly cast SQL numeric literals to `DOUBLE` when matching Parquet `float64` schemas.
  - Use `DeltaTable.to_pyarrow_table(engine="datafusion")` (`deltalake 1.7.0` deprecated the legacy `pyarrow` read engine).
- **Restricted Windows sandbox note**: `delta-rs` local atomic file rename fails with `os error 5` inside restricted OS sandboxes; native Windows PowerShell, Linux CI, and Fabric Python Notebooks succeed cleanly.

---

## 4. Alternatives Considered

| Option | Why Not Chosen for v1 |
| :--- | :--- |
| **PySpark 4.1 + `delta-spark` 4.2** (Fabric Runtime 2.0) | Over-engineered for ~300–450 MB; forces Docker + Java 21 + Python 3.13 split and slows local iteration. Revisit if daily volume exceeds single-node scale (>50 GB) or for a Spark-specific portfolio. |
| **`dbt-fabric` (Fabric Warehouse T-SQL)** | Requires live paid Fabric Warehouse capacity for every test run and introduces DuckDB ↔ T-SQL dialect translation macros for local testing. |
| **Polars + `deltalake` (no `dbt`)** | Fast on single node, but loses `dbt` SQL-first modelling, built-in `dbt snapshot` SCD2, automatic Lineage DAG, and a high-demand Sydney DA/BI/AE skill signal. |
| **Databricks** | Overlaps with Microsoft Fabric as a second Delta Lakehouse platform; blurs v1's focused Fabric + Power BI narrative (can be explored separately post-v1). |

---

## 5. Verification Evidence (Executed 2026-12-21 on Native Windows Python 3.12)

Executed in an isolated virtual environment (`Python 3.12.4`, Windows 11) before modifying the project `.venv`:
- **Installed versions (zero conflicts with `requirements.txt`)**:
  - `dbt-core==1.10.8`, `dbt-duckdb==1.12.0`, `duckdb==1.5.6`, `deltalake==1.7.0`, `pyarrow==19.0.1`, `ruff==0.17.8`
- **Existing ingestion suite in combined environment**: `pytest tests/test_pipeline.py -q` → **20 passed** (against `main` pre-T1 merge; T1 suite is 27 passed).
- **`dbt build` smoke test**: 3 models (`stg_weather`, `silver_weather`, `silver_quarantine`) + 1 singular reconciliation test (`assert_reconcile`) → **`Done. PASS=4 WARN=0 ERROR=0`** in **0.24 s**.
- **`deltalake` idempotent `MERGE` smoke test**:
  - Run #1: `version=1, rows=3` (`inserted=1, updated=1, copied=1`, `15 ms`)
  - Run #2 (same batch replayed): `version=2, rows=3` (`inserted=0, updated=2, copied=1`, `9 ms`) — **zero duplicates**.
- **Read-only DuckDB QA over Delta table**: `[('SYD_CBD', 2, 23.0), ('SYD_PARRAMATTA', 1, 24.5)]` — **PASSED**.
- **Still pending before `Accepted`**: Cross-model review (`AGENTS.md` §5.6) by Claude Fable 5.2 (or another distinct model). Cloud execution inside a live Microsoft Fabric Pure Python Notebook is validated in Phase 3.

---

## 6. Sources (Checked 2026-12-21)

- `dbt-duckdb` & `dbt-core` Python 3.12 compatibility: PyPI (`dbt-duckdb 1.12.0`, `dbt-core 1.10.8`) and `https://docs.getdbt.com/`
- `deltalake` (`delta-rs`) Python 3.12 & `DeltaTable.merge()` API: PyPI (`deltalake 1.7.0`) and `https://delta-io.github.io/delta-rs/`
- Microsoft Fabric Git integration & Python Notebooks: `https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format`, `https://learn.microsoft.com/en-us/fabric/data-engineering/using-python-experience-on-notebook`
- Power BI Projects (PBIP / TMDL / PBIR): `https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview`
- `fabric-cicd`: `https://microsoft.github.io/fabric-cicd/latest/`
