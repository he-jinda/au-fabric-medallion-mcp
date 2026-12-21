# AI Agent Handoff & Governance (`au-fabric-medallion-mcp`)

## 1. Project Identity
- **Project**: Sydney Weather & Transport Delay Lakehouse (`au-fabric-medallion-mcp`)
- **Scope (v1 Frozen)**: Enterprise-grade Microsoft Fabric & Power BI portfolio combining **Open-Meteo (3-year backfill + daily incremental)** and **TfNSW Sydney Trains GTFS-R v2 + Live Traffic Hazards (30-day automated snapshots)**.
- **Target Audience**: Australian (Sydney) Data Analyst, BI Developer (Power BI / Microsoft Fabric), and Analytics Engineering Hiring Managers.
- **Operating Model**: Local-first development (`dbt-duckdb` + `deltalake` + `pytest`) for FinOps cost control, followed by targeted Microsoft Fabric Pure Python Notebook & Power BI PBIP/TMDL validation.

---

## 2. Mandatory Onboarding Order (Read Before Acting)
Any AI agent (Claude Code, Google Antigravity, Cursor, Codex) starting a session MUST read these files in order before writing or modifying code:
1. `AGENTS.md` (this file — current state, guardrails, and sync rules)
2. Local-only private handover files (gitignored on the lead's workstation — read in full when present):
   - `docs/HANDOVER.md` (live state of every branch, review queue, execution queue, lead decisions and open issues)
   - `docs/LEAD_REQUIREMENTS.md` (consolidated, de-duplicated project-lead preferences and superseded decisions)
3. `docs/PLAN.md` (frozen v1 architecture blueprint, schemas, and roadmap)
4. `skills/core-data-qa/SKILL.md` (80% platform-agnostic data engineering guardrails)
5. `skills/fabric-adapter/SKILL.md` (20% Microsoft Fabric & Power BI specifics)
6. `docs/LESSONS_LEARNED.md` (historical bugs & pitfalls — avoid repeating past mistakes)
7. `docs/DEVLOG.md` (completed phases and architectural trade-offs)

After reading, follow `docs/HANDOVER.md` §1 (when present locally): sync with git, compare the real state with the handover, decide whether you are reviewing or executing, and read the local `docs/worklog/` record of any task you review or continue.

---

## 3. Current Project Status
- **Active Phase**: `Phase 2 — Medallion Transformations, Quarantine & AI A/B Benchmark`
- **Completed**:
  - [x] Phase 0: Finalised v1 `docs/PLAN.md`, `AGENTS.md`, `.gitignore`, `docs/BENCHMARK.md`, `skills/core-data-qa/SKILL.md`, and `skills/fabric-adapter/SKILL.md`.
  - [x] Phase 1: Initialised Git (`main` + orphan `data-snapshots`), pushed both branches to GitHub, scaffolded repository structure, `requirements.txt`, `.env.example`, `docs/ADR/ADR-001-utc-keys-and-snapshot-branch.md`, `docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`, and `docs/LEARNING_GUIDE.md` (gitignored). Implemented `src/ingestion/` (`base_extractor.py`, `open_meteo_extractor.py`, `tfnsw_trains_extractor.py`, `tfnsw_hazards_extractor.py`), `.github/workflows/scheduled_ingest.yml`, and `tests/test_pipeline.py` (10/10 `pytest` passing + live Open-Meteo 3-year backfill 105,312 rows & incremental 288 rows verified). Configured `TFNSW_API_KEY` GitHub Secret, confirmed first green GitHub Actions `backfill` run landing Parquet snapshots onto `data-snapshots`, and closed Phase 1 self-improvement loop in `skills/core-data-qa/SKILL.md`.
  - [x] Phase 1.5 (Hardening): Remediated peer-review findings — added gzipped raw payload archiving (`_raw_payloads/*.gz`) for ephemeral TfNSW feeds and JSON run manifests (`_manifests/*.json` for `SUCCESS`/`EMPTY`/`FAILED`) in `base_extractor.py`; implemented weekly `tfnsw_static_stops_extractor.py` (`v1/gtfs/schedule/sydneytrains`); authored `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` (Haversine 45 km nearest-centroid corridor rule + peak 30-min cadence); upgraded `scheduled_ingest.yml` (11x/day off-`:00` peak TfNSW, 1x/day Open-Meteo, 1x/week Static GTFS); added daily `snapshot_healthcheck.yml`; aligned `docs/PLAN.md` (deferred `Service Alerts` to v2); expanded `tests/test_pipeline.py` to 14/14 passing; verified both `scheduled_ingest.yml` (Run #2: 1,073 trains, 56 hazards, 1,213 static stops) and `snapshot_healthcheck.yml` (Run #1) live on GitHub Actions (`data-snapshots` commit `4f73e54`) and logged `LL-006` (regional stations & `Non Revenue` route labels) for Phase 2 `dim_station_scd2`.
  - [x] Phase 1.6 (Capture Window & Hazards Cadence — cross-model reviewed): widened `scheduled_ingest.yml` to 30 runs/day (`06:37`, every 30 min `07:07–18:37`, hourly `19:07–22:07`, `23:07` AEDT); Live Traffic Hazards ~hourly via `src/ingestion/cadence.py` (`>= 45` min); removed duplicated `raw_properties_json` from hazards Parquet + ZSTD (`147.7 KB → 16.3 KB`); added capture-completeness metric to `snapshot_healthcheck.yml`; added MIT `LICENSE`, `README.md`, and third-party data attribution; applied `LL-009` & `LL-010` guardrails to `skills/core-data-qa/SKILL.md`. **Open follow-ups**: re-check weekday snapshot sizes in mid-January (first weekday 2026-12-21: `≈ 1.13×`); disable capture schedules around `2027-02-16`.
  - [x] Phase 1.7 (Trains Cadence Restoration — cross-model reviewed R1 + R1b, merged at `f95d88e`): oversampled `scheduled_ingest.yml` to 59 slots/day + manifest-driven Sydney Trains cadence gate (`>= 20` min via `src/ingestion/cadence.py`, fail-open with `::warning::` + `MAX_COMPLETENESS_PCT=150` healthcheck bound); `tests/test_pipeline.py` **27/27 passing**; `ADR-002` §2.3/§2.4/§2.6/§3 amended; `LL-011`–`LL-014` logged. **Pending**: 24 h post-merge delivery measurement (E1) and lead decision on `LL-011`–`LL-013` guardrails.
- **Immediate Priority (Phase 2)**:
  - [ ] Finalise revised `ADR-003` (`dbt-duckdb` + `deltalake` + Fabric Pure Python Notebook + `fabric/workspace/` PBIP/TMDL — live Windows Python 3.12 smoke test passed).
  - [ ] Implement `src/quality/contracts.py` (validation rules + `--inject-anomalies`) and frozen acceptance tests.
  - [ ] Execute **Gemini 4 Neon (`feat/impl-gemini`) vs. Claude (`feat/impl-claude`)** A/B Benchmark on Silver cleansing, Quarantine routing, and idempotent Delta `MERGE`, and populate `docs/BENCHMARK.md`.

---

## 4. Non-Negotiable Engineering Guardrails
- **Read-Only MCP**: `mcp_server/server.py` is strictly read-only. Never expose DDL/DML tools (`DROP`, `DELETE`, `TRUNCATE`, `UPDATE`).
- **Secret Hygiene**: Load `TFNSW_API_KEY` strictly via environment variables (`.env` locally, GitHub Secrets in CI). Never hardcode keys, log `Authorization` headers, or commit `.env`.
- **Zero Silent Drops**: Route all invalid rows to `silver_quarantine` with `source_table`, `raw_payload_json`, `rule_failed`, `batch_id`, and `quarantined_ts_utc`.
- **Idempotency**: All Silver/Gold writes MUST use `MERGE` (Upsert) on composite keys. Double-running any batch must produce zero duplicates.
- **Timezone Discipline**: Primary keys and audit columns strictly in UTC (`*_utc`); preserve `event_ts_sydney` (`Australia/Sydney`) for reporting only.
- **Branch Hygiene**: Automated raw Parquet snapshots MUST be committed only to the `data-snapshots` branch — never pollute `main` with data files.
- **v1 Scope Freeze**: Do NOT add AEMO or out-of-scope features during v1; keep `base_extractor.py` extensible for v2.

---

## 5. Documentation Sync & Self-Improving Loop (Mandatory After Every Phase)
A phase is NOT complete until the agent updates all six streams:
1. **`AGENTS.md` (English)**: Update Section 3 (Current Project Status) and Section 6 (Key Commands).
2. **`docs/DEVLOG.md` (English)**: Append a STAR-ready engineering log (what was built, test proof, issues resolved, trade-offs).
3. **`docs/ADR/` (English)**: Add a concise ADR markdown file whenever a major architectural decision is made (e.g., `ADR-001-utc-keys-and-snapshot-branch.md`).
4. **`docs/LESSONS_LEARNED.md` + Skill Self-Improvement**:
   - Log every non-trivial bug/edge case encountered as `Error -> Root Cause -> Fix`.
   - Propose **1–2 concrete guardrail upgrades** to either `skills/core-data-qa/SKILL.md` (if platform-agnostic) or `skills/fabric-adapter/SKILL.md` (if Fabric/Power BI specific) and apply upon approval.
   - **Lessons become tests**: Each lesson that can be expressed as an assertion ships with a regression test, or names a pending test in its entry if the code does not exist yet (see `LL-007`, `LL-008`).
   - **Skill hygiene**: When applying upgrades, also merge duplicates and delete or rewrite superseded rules — prune, don't only append.
5. **`docs/LEARNING_GUIDE.md` (Traditional Chinese, keeping English technical terms — gitignored)**:
   - Step-by-step reproduction commands to rebuild the phase from scratch.
   - Deep-dive "Why" explanations of underlying data engineering concepts.
   - When to Use / When to Avoid (anti-patterns) and Cross-Domain Extensibility (e.g., banking, retail, AEMO).
   - Likely Sydney Data Engineer interview follow-up questions & answer outlines.
6. **Cross-Model Review Gate**:
   - Before a phase is marked complete — and before any ADR is marked `Accepted` — a **different AI model/platform** than the one that authored the work reviews the diff and ADRs (e.g., Antigravity authors → Claude reviews, or vice versa).
   - The reviewer validates rules against real `data-snapshots` data where possible and reports findings as `Must fix` / `Should fix` / `Note`.
   - Findings the author missed are logged in `docs/LESSONS_LEARNED.md` (stream 4). The human project lead decides what is accepted.

### 5.7 Local-Only Work Records, Live Handover & Requirements Ledger (Mandatory on Local Workstation)
To keep the public GitHub repository curated for hiring managers while preserving full technical traceability across Antigravity and Claude Code sessions, the following files are **gitignored (local-only on the project lead's workstation)** and MUST be maintained after every *part* of work:
1. **Work record** in `docs/worklog/` (following `docs/worklog/README.md`: goal, starting evidence, commands, files changed, decisions, verification evidence, what was **not** verified, how to review/continue, rollback).
2. **Live handover** in `docs/HANDOVER.md` (overwritten in place with current branch state, review queue, execution queue, lead decisions, and open issues).
3. **Consolidated lead requirements** in `docs/LEAD_REQUIREMENTS.md` (merge and deduplicate every new or repeated preference/decision from the project lead; move superseded choices to the history table so no AI re-asks settled questions).
4. **Session pointer** in Section 7 below (refreshed when public `main` milestones change; ≤10 lines).

Rules: state exact model IDs and commit SHAs; never claim an unrun check; show diffs and wait for project-lead approval before every public commit, push, or merge. Public phase-level history belongs in `docs/DEVLOG.md`.

---

## 6. Key Local Commands
```bash
# Environment setup
python -m venv .venv
source .venv/bin/activate      # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt

# Phase 1 / 1.5 ingestion (local test)
python -m src.ingestion.open_meteo_extractor --mode backfill --years 3
python -m src.ingestion.open_meteo_extractor --mode incremental --past-days 2
python -m src.ingestion.tfnsw_trains_extractor
python -m src.ingestion.tfnsw_hazards_extractor
python -m src.ingestion.tfnsw_static_stops_extractor

# Capture cadence gate (prints true/false; used by scheduled_ingest.yml for ~30-min trains and ~hourly hazards)
python -m src.ingestion.cadence --bronze-root data/bronze --table-name raw_tfnsw_train_trip_updates --min-interval-minutes 20
python -m src.ingestion.cadence --bronze-root data/bronze --table-name raw_tfnsw_traffic_hazards --min-interval-minutes 45

# Run full test suite
pytest tests/test_pipeline.py -v

# Run local read-only FastMCP QA server (Phase 3+)
python mcp_server/server.py
```

---

## 7. Session Handoff (Pointer — Max 10 Lines)
- **Local-only private handover & records (gitignored)**: read `docs/HANDOVER.md`, `docs/LEAD_REQUIREMENTS.md`, and `docs/worklog/` on the local workstation before acting.
- **Last updated**: 2026-12-21 12:50 AEDT — Google Antigravity, Gemini 4 Neon (High), on `main`.
- **Headline**: T1 (`e24db44`) passed R1b and is merged into `main` (`f95d88e`, 27/27 `pytest`). Internal handover/worklog/proposal files are now gitignored (local-only). Engine decision D1 is `dbt-duckdb` + `deltalake` (Windows Python 3.12 smoke test passed); revised `ADR-003` is up next on `docs/t7-adr-003-dbt-duckdb`.
