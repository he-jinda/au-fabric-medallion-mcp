# AI Agent Governance & Operating Rules (`au-fabric-medallion-mcp`)

## 1. Project Identity
- **Project**: Sydney Weather & Transport Delay Lakehouse (`au-fabric-medallion-mcp`)
- **Scope (v1 Frozen)**: End-to-end **Microsoft Fabric & Power BI** portfolio combining **Open-Meteo (3-year backfill + daily incremental)** with **TfNSW Sydney Trains GTFS-R v2, Live Traffic Hazards GeoJSON, and weekly Static GTFS (60-day automated snapshots)**.
- **Target Audience**: Australian (Sydney) Data Analyst, BI Developer (Power BI / Microsoft Fabric), and Analytics Engineering Hiring Managers.
- **Operating Model**: Local-first FinOps (`dbt-duckdb` + `deltalake` + `pytest` on Python 3.12), followed by Microsoft Fabric Pure Python Notebook & Power BI PBIP/TMDL validation.

---

## 2. Mandatory Onboarding Order (Read Before Acting)
Any AI agent (Claude Code, Google Antigravity, Cursor, Codex) starting a session MUST read these files in order before modifying code:
1. `AGENTS.md` (this file — governance, guardrails, and review gates)
2. `docs/PLAN.md` (frozen v1 architecture blueprint, schemas, and roadmap)
3. `skills/core-data-qa/SKILL.md` (80% platform-agnostic data engineering guardrails)
4. `skills/project-sydney-fabric/SKILL.md` (20% Microsoft Fabric, `dbt-duckdb`/Delta & Power BI PBIP/TMDL rules)
5. `docs/ADR/` (`ADR-001`..`ADR-003`): read the decisions (§2) of the records that your task touches
6. **Local-only private handover & logs (gitignored on the project lead's workstation — read when present)**:
   - `docs/HANDOVER.md` (live branch state, review/execution queues, lead decisions, open issues)
   - `docs/LEAD_REQUIREMENTS.md` (consolidated, de-duplicated project-lead preferences and superseded choices)
   - `docs/DEVLOG.md` (latest phase), `docs/LESSONS_LEARNED.md` (on demand), and relevant records under `docs/worklog/`

---

## 3. Current Project Status
- **Active Phase**: `Phase 3 – 4 — Power BI, Fabric validation & read-only MCP` (Phase 2 is done)
- **Completed**:
  - [x] **Phase 0**: Architecture blueprint (`docs/PLAN.md`), AI governance (`AGENTS.md`, `skills/`, `CLAUDE.md`, `GEMINI.md`), and A/B benchmark rubric (`docs/BENCHMARK.md`).
  - [x] **Phase 1 – 1.7**: Dual Bronze ingestion (Open-Meteo + TfNSW Trains/Hazards/Static GTFS), isolated `data-snapshots` branch with `.gz` replay archives & JSON run manifests, oversampled 59-slot cron with 20-min manifest-driven fail-open cadence gate & alarms, daily freshness/completeness health check, MIT `LICENSE` + `README.md` CC BY 4.0 data attribution, `ADR-001` & `ADR-002`, and `27/27` ingestion `pytest` passing.
  - [x] **Pre-Phase 2 Foundation**: Cross-model review (`R2` / `R2b` / `R2c`) & acceptance of `ADR-003` (`dbt-duckdb` + `deltalake` + Fabric Pure Python Notebook + `fabric/workspace/` PBIP/TMDL + pinned `constraints-dev.txt` + `tests/test_transform_smoke.py`; `33/33` dev `pytest` passing), and Phase 1.6–2 guardrail upgrades (`LL-009`..`LL-013`, `LL-015`, `LL-018`) integrated into `skills/`.
  - [x] **Data contract & CI**: `src/quality/contracts.py` with consistency tests, and `ci_tests.yml` (`ruff` + lean and dev `pytest` on push / PR to `main`).
  - [x] **Black-box acceptance tests frozen**: `tests/test_silver_acceptance.py` (normal cases) and `tests/test_silver_adversarial.py` (adversarial cases), each reviewed by the other model.
  - [x] **Silver & A/B benchmark**: Silver, quarantine and audit Delta tables (`src/transform/`, `transform/`); results in `docs/BENCHMARK.md`.
  - [x] **Gold star schema**: `dim_date` (AU FY), `dim_time_hour`, `dim_corridor`, `dim_station_scd2` (window functions over `snapshot_ts_utc`), three fact tables and `vw_rain_vs_train_delay_impact`; rules in `ADR-002` §2.2–2.3 and `src/quality/gold_contracts.py`, checked by a second calculation in pandas (`tests/gold_independent_check.py`).
  - [x] **End-of-phase check of Phase 2** (`skills/phase-review/SKILL.md`): Silver and Gold recalculated on real data without differences; three slow joins fixed.
  - [x] **Local Power BI project** (`fabric/`): TMDL semantic model and a six-page PBIR report, checked by `tests/test_power_bi_model.py`.
  - [x] **Read-only `FastMCP` server** (`mcp_server/`): four fixed checks, tested in `tests/test_mcp_server.py`.
  - [x] **Data dictionary** (`docs/DATA_DICTIONARY.md`): every table, column and measure, checked by `tests/test_data_dictionary.py`. Edit it by hand together with the contract or the model.
- **Next Up (Phase 3 – 4)**:
  - [ ] Microsoft Fabric validation, then portfolio polish.

---

## 4. Non-Negotiable Engineering Guardrails
Do not duplicate guardrail prose here; enforce the authoritative rules directly from the two skills:
- **Platform-Agnostic Data & QA Rules**: [`skills/core-data-qa/SKILL.md`](skills/core-data-qa/SKILL.md) §1–§3 (strictly read-only MCP, secret hygiene, zero silent drops, business-table `MERGE` vs. Quarantine/Audit atomic per-batch replace, period-scoped identifiers, evidence-based rules, fail-open state-driven scheduling with alarms, UTC keys & UTC SQL sessions, isolated snapshot branch hygiene).
- **Microsoft Fabric, Delta/Direct Lake & Sydney Domain Rules**: [`skills/project-sydney-fabric/SKILL.md`](skills/project-sydney-fabric/SKILL.md) §1–§3 (`TIMESTAMPTZ`-only Direct Lake protocol `1`, `TimeZone: UTC` DuckDB session pin, per-batch reconciliation, deterministic window-function `dim_station_scd2`, `src/quality/contracts.py` single source of truth, and v1 scope freeze — no AEMO / Service Alerts until v2).

---

## 5. Governance, Cross-Model Review & Local Records
- **Cross-Model Review Gate**: Before any Phase closes or any ADR is marked `Accepted`, a **different AI model/platform** than the author reviews the diff/ADR against real `data-snapshots` data (`Must fix` / `Should fix` / `Note`). The human project lead approves every commit, push, merge, ADR acceptance, and `SKILL.md` upgrade.
- **End-of-Phase Review**: When the last task of a phase is merged, run [`skills/phase-review/SKILL.md`](skills/phase-review/SKILL.md) before the next phase starts, without waiting to be asked.
- **Lessons Become Tests & Skill Hygiene**: Every recurring lesson ships with a regression test; prune/merge duplicate rules when upgrading `skills/`.
- **Public vs. Local-Only Records**: Keep public `main` curated for hiring managers (`README.md`, `docs/PLAN.md`, `docs/ADR/`, `docs/BENCHMARK.md`, `docs/DATA_DICTIONARY.md`). Detailed work records (`docs/worklog/`), live handover (`docs/HANDOVER.md`), consolidated preferences (`docs/LEAD_REQUIREMENTS.md`), detailed logs (`docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`), and Traditional Chinese study notes (`docs/LEARNING_GUIDE.md`) are gitignored and maintained only by sessions running on the project lead's local workstation.
- **After Every Part of Work (Local Workstation Sessions)**: Before reporting a part as done on the local workstation, write its work record, overwrite `docs/HANDOVER.md`, and add a beginner-level section to `docs/LEARNING_GUIDE.md` (what was done, which option was chosen and why, and where the technique applies). Standing requirements in `docs/LEAD_REQUIREMENTS.md` take precedence when present.

---

## 6. Key Local Commands
```bash
# Environment setup (Python 3.12)
python -m venv .venv
source .venv/bin/activate      # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt                           # Lean ingestion only
pip install -r requirements-dev.txt -c constraints-dev.txt  # Phase 2-4 transforms, Delta & lint
pip install -r requirements-mcp.txt -c constraints-dev.txt  # Read-only MCP server

# Phase 1 ingestion & cadence checks
python -m src.ingestion.open_meteo_extractor --mode incremental --past-days 2
python -m src.ingestion.tfnsw_trains_extractor
python -m src.ingestion.tfnsw_hazards_extractor
python -m src.ingestion.tfnsw_static_stops_extractor
python -m src.ingestion.cadence --bronze-root data/bronze --table-name raw_tfnsw_train_trip_updates --min-interval-minutes 20

# Phase 2: build the Silver, quarantine and audit Delta tables, then Gold from them
python -m src.transform.silver_delta_writer --bronze-root data/bronze --lakehouse-root data/lakehouse
python -m src.transform.gold_delta_writer --bronze-root data/bronze --lakehouse-root data/lakehouse

# Test suite & read-only MCP server
pytest -n auto --dist worksteal   # needs requirements-dev.txt and requirements-mcp.txt; plain `pytest` also works
python mcp_server/server.py
```
