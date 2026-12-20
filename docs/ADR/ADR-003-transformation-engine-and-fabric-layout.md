# ADR-003: Transformation Engine, Local Spark Environment & Fabric / Power BI Repository Layout

- **Status**: Proposed — *pending cross-model review (`AGENTS.md` §5.6) and a passing smoke test (§2.4). Nothing in this ADR has been executed yet; see §5.*
- **Date**: 2026-12-21
- **Deciders**: Project Lead (`au-fabric-medallion-mcp`) — engine choice confirmed by the project lead on 2026-12-21
- **Related Docs**: `docs/PLAN.md`, `docs/BENCHMARK.md`, `docs/proposals/2026-12-19-pre-phase2-proposal.md` (B1, B2, B5), `docs/proposals/2026-12-21-handoff-to-code.md` (T7), `skills/fabric-adapter/SKILL.md`

---

## 1. Context

Phase 2 builds Bronze → Silver / Quarantine → Gold / SCD2, and the Gemini vs Claude A/B benchmark task *is* the Silver `MERGE`. Three things therefore have to be fixed before either benchmark branch is opened, otherwise the two arms would be solving different problems:

1. **Which engine runs the transformations.** `PLAN.md` says "DuckDB / PySpark" without choosing. The guardrails (idempotent Delta `MERGE`, within-batch de-duplication before `MERGE`) are written in Delta Lake terms.
2. **Which versions.** Code that passes locally must behave the same on Microsoft Fabric, so local versions have to follow a specific Fabric runtime, not "latest".
3. **Where Fabric and Power BI items live in the repository.** `PLAN.md` lists flat files (`fabric/notebooks/02_silver_cleanse_quarantine.py`, `powerbi/semantic_model/`), which is not the folder format Fabric Git integration or Power BI projects use.

**Facts read from official pages on 2026-12-21** (sources in §6):

| Fact | Value |
| :-- | :-- |
| Fabric default runtime for new workspaces | **Runtime 2.0 — GA**, end of support 2028-08-31 |
| Runtime 2.0 components | Apache Spark **4.1**, Delta Lake **4.2**, Python **3.13**, Java **21**, Scala 2.13, Azure Linux 3.0 |
| Runtime 1.3 (Spark 3.5.5, Delta 3.2, Python 3.11, Java 11) | **End of support announced**; long-term support only through March 2027 |
| Delta Lake 4.2.x ↔ Apache Spark | compatible with Spark 4.0.x and 4.1.x |
| `delta-spark` 4.2.x on PyPI | only `4.2.0`; it declares `pyspark>=4.0.1,<=4.1.1` |
| `pyspark` 4.1.x on PyPI | `4.1.0` … `4.1.4` |
| Fabric Git format for a notebook | folder `<DisplayName>.Notebook/` containing `.platform` and `notebook-content.py`; cell output is not synced |
| Power BI project (PBIP) | `<Name>.pbip`, `<Name>.SemanticModel/` (`definition.pbism` + `definition/` TMDL folder), `<Name>.Report/` (`definition.pbir`) |
| `fabric-cicd` | open-source Python library for code-first deployment of Fabric workspace items; supports Notebook, Lakehouse, Environment, SemanticModel, Report; Python 3.11–3.15 |

**This machine** (the project lead's Windows 11 workstation, checked 2026-12-21): Java 11, no Docker, no WSL. It cannot run the pinned Spark stack today.

---

## 2. Decisions

### 2.1 Engine: PySpark + Delta Lake for Silver and Gold; DuckDB only for read-only QA
- All Silver and Gold transformations are written in **PySpark with Delta Lake** (`delta-spark`), using Delta `MERGE` for every upsert.
- **DuckDB** is used only by the read-only MCP QA server (Phase 3) and for ad-hoc inspection. It never writes Silver or Gold. Bronze ingestion (`src/ingestion/`) stays on pandas / pyarrow and is not changed by this ADR.
- **Why Spark — stated plainly**: the data is tens of megabytes; Spark is **not** chosen for volume. It is chosen because (a) Fabric notebooks run Spark, so the same `MERGE` code runs locally and on Fabric; (b) the target audience hires for Spark / Delta skills; and (c) the benchmark task is a Delta `MERGE`, which needs one engine for both arms.

### 2.2 Versions: follow Fabric Runtime 2.0
- Target runtime: **Fabric Runtime 2.0** (the GA default). Runtime 1.3 is rejected because its support ends around the time this project reaches Fabric validation (Phase 3).
- Pins, in a new `requirements-dev.txt`:
  - `pyspark==4.1.1` — the highest 4.1 release that `delta-spark` 4.2.0 accepts (`pyspark<=4.1.1`).
  - `delta-spark==4.2.0` — the only 4.2 release, matching the runtime's Delta Lake 4.2.
  - `ruff` for linting.
- `requirements.txt` is **not** changed: the scheduled ingest installs it on every run and must stay lean and stable during the capture window.
- Python **3.13** and Java **21** for everything that imports Spark, matching the runtime. The scheduled ingest stays on Python 3.12 until the capture window closes.
- When Microsoft moves the runtime's Spark or Delta version, the pins are updated in one commit together with a re-run of the full test suite.

### 2.3 Local development: Dev Container first, WSL2 second, no native Windows Spark
- Spark tests and pipelines run in a **Dev Container** (Python 3.13 + Java 21, `pip install -r requirements-dev.txt`), which is the same image definition GitHub Codespaces and CI can use. **WSL2** with the same versions is the fallback.
- **Native Windows Spark is not supported** in this project (no `winutils` workarounds), so local behaviour matches the Linux-based Fabric runtime.
- The existing ingestion tests (`tests/test_pipeline.py`) must keep running on plain Windows without Spark installed; Spark tests live in separate test modules.
- Spark tests use one session-scoped local `SparkSession` (`local[2]`) built with `configure_spark_with_delta_pip`, writing Delta tables under the git-ignored `data/` directory or a temp directory.

### 2.4 Gate: a smoke test must pass before any pipeline code is written
The following must run green in the Dev Container (and later in CI) before Silver code or acceptance tests are written. It proves the pinned versions install together, a Delta table can be written, and `MERGE` works:

```python
from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import SparkSession

builder = (SparkSession.builder.master("local[2]").appName("smoke")
           .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
           .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
spark = configure_spark_with_delta_pip(builder).getOrCreate()
path = "/tmp/adr003_smoke_delta"
spark.createDataFrame([(1, "a")], "id INT, v STRING").write.format("delta").mode("overwrite").save(path)
updates = spark.createDataFrame([(1, "b"), (2, "c")], "id INT, v STRING")
(DeltaTable.forPath(spark, path).alias("t").merge(updates.alias("s"), "t.id = s.id")
 .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
assert sorted(r.v for r in spark.read.format("delta").load(path).collect()) == ["b", "c"]
print(spark.version)
```

The first run downloads the Delta JARs, so it needs network access.

### 2.5 Code layout: logic in `src/`, notebooks are thin wrappers
- All transformation logic lives in importable modules under `src/`, with public entry points defined by `src/quality/contracts.py` (handoff T7 step 3). These modules must not call Fabric-only APIs (for example `notebookutils`) or rely on Fabric-only Delta settings (for example V-Order).
- A Fabric notebook only: reads parameters, resolves Lakehouse paths, calls one `src/` entry point, and writes the audit row. Fabric-specific session settings belong in the notebook, not in `src/`.
- `src/` reaches the Fabric Spark session as a **built wheel**. The preferred mechanism is a Fabric Environment item with the wheel as a custom library; the exact mechanism is validated in Phase 3 (open item, §5).
- **Benchmark deliverable**: the A/B benchmark is scored on the Silver transformation module under `src/` and its tests, plus the thin wrapper notebook. `docs/BENCHMARK.md` is updated accordingly.

### 2.6 Repository layout for Fabric and Power BI items
One directory, `fabric/workspace/`, holds every Fabric workspace item in the official Git format, so it can be connected to a workspace with Fabric Git integration or deployed with `fabric-cicd`:

```text
fabric/
├── workspace/                                    # the folder a Fabric workspace is connected to / deployed from
│   ├── 01_bronze_ingest.Notebook/
│   │   ├── .platform                             # item type, display name, logicalId (never edit logicalId)
│   │   └── notebook-content.py                   # thin wrapper over src/
│   ├── 02_silver_cleanse_quarantine.Notebook/
│   ├── 03_gold_star_schema_scd2.Notebook/
│   ├── SydneyWeatherTransport.SemanticModel/     # definition.pbism + definition/ (TMDL)
│   ├── SydneyWeatherTransport.Report/            # definition.pbir
│   └── SydneyWeatherTransport.pbip
└── sql/
    └── qa_reconciliation.sql
```

- This replaces `fabric/notebooks/*.py` and `powerbi/semantic_model/` in `PLAN.md` §3. The Power BI project sits beside the notebooks because a Fabric workspace connects to a single folder.
- `.platform` files are created by Fabric (or by Power BI Desktop for PBIP) and committed as generated; item folders are not renamed by hand.
- **Deployment option**: `fabric-cicd` (code-first, Python) for Phase 3. It is not installed until then and is not added to `requirements-dev.txt` now.
- The existing empty scaffold directories (`fabric/notebooks/`, `powerbi/semantic_model/`) are moved only once this ADR is accepted.

---

## 3. Consequences

### Positive
- Both benchmark arms target the same engine, versions and deliverable shape.
- The `MERGE` that is tested locally is the `MERGE` that runs on Fabric: same Spark minor version, same Delta minor version, same Python and Java major versions.
- Notebook diffs stay small and reviewable; almost all logic is covered by `pytest` without a Fabric capacity (FinOps).
- The repository is deployable by either Fabric Git integration or `fabric-cicd` without restructuring later.

### Trade-offs and risks
- **Local setup cost**: Spark cannot run on the lead's workstation as it is today. Docker Desktop, WSL2, or a cloud dev container (GitHub Codespaces) is required before Phase 2 code can be run locally. Until one of them exists, Spark tests can run only in CI.
- **Spark for megabytes** is slower to start and heavier than DuckDB or `deltalake` for this volume. Accepted for the reasons in §2.1.
- **Open-source Delta is not Fabric's Delta build.** Fabric-specific features are not exercised by local tests; they are confined to notebooks and checked in Phase 3.
- **Spark 4 behaviour changes** relative to Spark 3.5 material (which most public examples still target): Microsoft's Runtime 2.0 migration guide must be read before Phase 3. It was not read for this ADR.
- **Two Python versions for a while**: ingestion on 3.12 (unchanged mid-capture), transformations on 3.13.
- **Patch-level drift**: Fabric documents Spark as "4.1" without a patch number, so `pyspark==4.1.1` may differ from the runtime's patch version.

---

## 4. Alternatives Considered

| Option | Why not chosen for v1 |
| :-- | :-- |
| `deltalake` (delta-rs) + DuckDB / Polars in Fabric Python notebooks | Lighter, runs natively on Windows and would be sufficient for this data volume, but does not demonstrate Spark / Delta `MERGE` skills and would change the benchmark task. A reasonable choice for a volume-driven decision. |
| Pin to Fabric Runtime 1.3 (Spark 3.5, Delta 3.2) | End of support announced; long-term support ends March 2027, around the project's Fabric validation. |
| Latest `pyspark` / `delta-spark` from PyPI (4.3 / 4.5) | Ahead of every Fabric runtime; local results would not predict Fabric behaviour. |
| Native Windows Spark | Needs `winutils` workarounds and differs from the Linux runtime; local passes would not be trustworthy. |
| Transformation logic inside notebooks | Not unit-testable without a Fabric capacity; large, noisy diffs; cannot be shared between benchmark arms and CI. |
| Separate top-level `powerbi/` project folder | A Fabric workspace connects to one folder; splitting items across two folders prevents a single Git connection or deployment. |

---

## 5. Evidence Still Required Before `Accepted`

Per `skills/core-data-qa/SKILL.md` (Evidence-Based Rule Acceptance), this ADR stays `Proposed` until:

1. The §2.4 smoke test passes in a Dev Container built from the §2.2 pins (Python 3.13, Java 21), and its output (`spark.version`) is recorded here.
2. `pip install -r requirements-dev.txt` resolves on Python 3.13 together with the existing `requirements.txt` packages.
3. A different AI model reviews this ADR (`AGENTS.md` §5.6).

**Open items for Phase 3** (do not block acceptance): the mechanism for installing the `src/` wheel into the Fabric session; whether DuckDB reads the Delta tables directly for the MCP QA server; the Runtime 2.0 migration guide.

**Follow-ups in other files** (not done here to avoid conflicts with open branches): `AGENTS.md` §3 and `skills/fabric-adapter/SKILL.md` §1 still refer to `fabric/notebooks/`; a `.devcontainer/` definition; a CI job that runs the smoke test (handoff T5 specifies Python 3.12 — Spark tests need 3.13).

---

## 6. Sources (read 2026-12-21)

- Fabric runtimes and lifecycle: `https://learn.microsoft.com/en-us/fabric/data-engineering/runtime`, `.../runtime-2-0`, `.../runtime-1-3`, `.../lifecycle`
- Delta Lake ↔ Spark compatibility and Python setup: `https://docs.delta.io/latest/releases.html`, `https://docs.delta.io/latest/quick-start.html`
- Package versions and declared dependencies: PyPI JSON API for `pyspark`, `delta-spark`, `ruff`, `fabric-cicd`
- Fabric Git format: `https://learn.microsoft.com/en-us/fabric/cicd/git-integration/source-code-format`, `https://learn.microsoft.com/en-us/fabric/data-engineering/notebook-source-control-deployment`
- Power BI projects: `https://learn.microsoft.com/en-us/power-bi/developer/projects/projects-overview`, `.../projects-dataset`
- `fabric-cicd`: `https://microsoft.github.io/fabric-cicd/latest/`
