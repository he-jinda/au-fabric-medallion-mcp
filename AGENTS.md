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
4. `skills/fabric-adapter/SKILL.md` (20% Microsoft Fabric, `dbt-duckdb`/Delta & Power BI PBIP/TMDL rules)
5. `docs/ADR/` (Architecture Decision Records `ADR-001`..`ADR-003`)
6. **Local-only private handover & logs (gitignored on the project lead's workstation — read when present)**:
   - `docs/HANDOVER.md` (live branch state, review/execution queues, lead decisions, open issues)
   - `docs/LEAD_REQUIREMENTS.md` (consolidated, de-duplicated project-lead preferences and superseded choices)
   - `docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`, and relevant records under `docs/worklog/`

---

## 3. Current Project Status
- **Active Phase**: `Phase 2 — dbt-duckdb / Delta Lake Medallion, Quarantine & AI A/B Benchmark`
- **Completed**:
  - [x] **Phase 0**: Architecture blueprint (`docs/PLAN.md`), AI governance (`AGENTS.md`, `skills/`), and A/B benchmark rubric (`docs/BENCHMARK.md`).
  - [x] **Phase 1 – 1.7**: Dual Bronze ingestion (Open-Meteo + TfNSW Trains/Hazards/Static GTFS), isolated `data-snapshots` branch with `.gz` replay archives & JSON run manifests, oversampled 59-slot cron with 20-min manifest-driven fail-open cadence gate, daily freshness/completeness health check, MIT `LICENSE` + `README.md`, `ADR-001` & `ADR-002`, and `27/27` `pytest` passing.
- **Next Up (Phase 2 – 4)**:
  - [x] Cross-model review (`R2` / `R2b` / `R2c`) & acceptance of `ADR-003` on 2026-12-21 (`dbt-duckdb` + `deltalake` + Fabric Pure Python Notebook + `fabric/workspace/` PBIP/TMDL; Windows Python 3.12 smoke suite passing).
  - [ ] Build `src/quality/contracts.py`, frozen acceptance tests, Gemini vs. Claude A/B Benchmark (`docs/BENCHMARK.md`), and Gold Star Schema (`dim_date` AU FY, `dim_time_hour`, `dim_station_scd2` via window-function `dbt` model over `snapshot_ts_utc`).
  - [ ] Build strictly read-only `FastMCP` QA server, CI (`pytest` + `ruff` + `dbt test`), Fabric validation, and Power BI PBIP/TMDL interactive report.

---

## 4. Non-Negotiable Engineering Guardrails
All engineering guardrails are enforced from [`skills/core-data-qa/SKILL.md`](skills/core-data-qa/SKILL.md) §1 and [`skills/fabric-adapter/SKILL.md`](skills/fabric-adapter/SKILL.md):
- **Read-Only MCP**: Never expose DDL/DML tools (`DROP`, `DELETE`, `TRUNCATE`, `UPDATE`) through `mcp_server/server.py`.
- **Secret Hygiene**: Load `TFNSW_API_KEY` strictly via environment variables / GitHub Secrets; never log `Authorization` headers or commit `.env`.
- **Zero Silent Drops & Idempotency**: Route every rejected row to `silver_quarantine` with `rule_failed` and `batch_id`; upsert all Silver/Gold tables via Delta `MERGE` on composite UTC keys (`*_utc`; `event_ts_sydney` for reporting only).
- **Branch & Scope Hygiene**: Automated Parquet snapshots land exclusively on `data-snapshots`; keep v1 strictly scoped (no AEMO / Service Alerts until v2).

---

## 5. Governance, Cross-Model Review & Local Records
- **Cross-Model Review Gate**: Before any Phase closes or any ADR is marked `Accepted`, a **different AI model/platform** than the author reviews the diff/ADR against real `data-snapshots` data (`Must fix` / `Should fix` / `Note`). The human project lead approves every commit, push, merge, ADR acceptance, and `SKILL.md` upgrade.
- **Lessons Become Tests & Skill Hygiene**: Every recurring lesson ships with a regression test; prune/merge duplicate rules when upgrading `skills/`.
- **Public vs. Local-Only Records**: Keep public `main` curated for hiring managers (`README.md`, `docs/PLAN.md`, `docs/ADR/`, `docs/BENCHMARK.md`, `docs/DATA_DICTIONARY.md`). Maintain detailed step-by-step work records (`docs/worklog/`), live handover (`docs/HANDOVER.md`), consolidated preferences (`docs/LEAD_REQUIREMENTS.md`), detailed logs (`docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`), and Traditional Chinese study notes (`docs/LEARNING_GUIDE.md`) locally on disk (gitignored).
- **After Every Part of Work (Local Records)**: Before reporting a part as done, write its work record, overwrite the live handover, and add a beginner-level section to the local study notes (`docs/LEARNING_GUIDE.md`): what was done, which option was chosen and why, and where the technique applies. The project lead's standing requirements in `docs/LEAD_REQUIREMENTS.md` take precedence when present.

---

## 6. Key Local Commands
```bash
# Environment setup (Python 3.12)
python -m venv .venv
source .venv/bin/activate      # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Phase 1 ingestion & cadence checks
python -m src.ingestion.open_meteo_extractor --mode incremental --past-days 2
python -m src.ingestion.tfnsw_trains_extractor
python -m src.ingestion.tfnsw_hazards_extractor
python -m src.ingestion.tfnsw_static_stops_extractor
python -m src.ingestion.cadence --bronze-root data/bronze --table-name raw_tfnsw_train_trip_updates --min-interval-minutes 20

# Test suite & read-only MCP QA server (Phase 3+)
pytest tests/test_pipeline.py -v
python mcp_server/server.py
```
