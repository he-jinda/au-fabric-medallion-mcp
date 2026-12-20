# AI Agent Handoff & Governance (`au-fabric-medallion-mcp`)

## 1. Project Identity
- **Project**: Sydney Weather & Transport Delay Lakehouse (`au-fabric-medallion-mcp`)
- **Scope (v1 Frozen)**: Enterprise-grade Microsoft Fabric & Power BI portfolio combining **Open-Meteo (3-year backfill + daily incremental)** and **TfNSW Sydney Trains GTFS-R v2 + Live Traffic Hazards (30-day automated snapshots)**.
- **Target Audience**: Australian (Sydney) Data Engineering & Analytics Engineering Hiring Managers.
- **Operating Model**: Local-first development (DuckDB / Local PySpark + `pytest`) for FinOps cost control, followed by targeted Microsoft Fabric validation.

---

## 2. Mandatory Onboarding Order (Read Before Acting)
Any AI agent (Claude Code, Google Antigravity, Cursor, Codex) starting a session MUST read these files in order before writing or modifying code:
1. `AGENTS.md` (this file — current state, guardrails, and sync rules)
2. `docs/PLAN.md` (frozen v1 architecture blueprint, schemas, and roadmap)
3. `skills/core-data-qa/SKILL.md` (80% platform-agnostic data engineering guardrails)
4. `skills/fabric-adapter/SKILL.md` (20% Microsoft Fabric & Power BI specifics)
5. `docs/LESSONS_LEARNED.md` (historical bugs & pitfalls — avoid repeating past mistakes)
6. `docs/DEVLOG.md` (completed phases and architectural trade-offs)

---

## 3. Current Project Status
- **Active Phase**: `Phase 2 — Medallion Transformations, Quarantine & AI A/B Benchmark`
- **Completed**:
  - [x] Phase 0: Finalised v1 `docs/PLAN.md`, `AGENTS.md`, `.gitignore`, `docs/BENCHMARK.md`, `skills/core-data-qa/SKILL.md`, and `skills/fabric-adapter/SKILL.md`.
  - [x] Phase 1: Initialised Git (`main` + orphan `data-snapshots`), pushed both branches to GitHub, scaffolded repository structure, `requirements.txt`, `.env.example`, `docs/ADR/ADR-001-utc-keys-and-snapshot-branch.md`, `docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`, and `docs/LEARNING_GUIDE.md` (gitignored). Implemented `src/ingestion/` (`base_extractor.py`, `open_meteo_extractor.py`, `tfnsw_trains_extractor.py`, `tfnsw_hazards_extractor.py`), `.github/workflows/scheduled_ingest.yml`, and `tests/test_pipeline.py` (10/10 `pytest` passing + live Open-Meteo 3-year backfill 105,312 rows & incremental 288 rows verified). Configured `TFNSW_API_KEY` GitHub Secret, confirmed first green GitHub Actions `backfill` run landing Parquet snapshots onto `data-snapshots`, and closed Phase 1 self-improvement loop in `skills/core-data-qa/SKILL.md`.
  - [x] Phase 1.5 (Hardening): Remediated peer-review findings — added gzipped raw payload archiving (`_raw_payloads/*.gz`) for ephemeral TfNSW feeds and JSON run manifests (`_manifests/*.json` for `SUCCESS`/`EMPTY`/`FAILED`) in `base_extractor.py`; implemented weekly `tfnsw_static_stops_extractor.py` (`v1/gtfs/schedule/sydneytrains`); authored `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` (Haversine 45 km nearest-centroid corridor rule + peak 30-min cadence); upgraded `scheduled_ingest.yml` (11x/day off-`:00` peak TfNSW, 1x/day Open-Meteo, 1x/week Static GTFS); added daily `snapshot_healthcheck.yml`; aligned `docs/PLAN.md` (deferred `Service Alerts` to v2); expanded `tests/test_pipeline.py` to 14/14 passing; verified both `scheduled_ingest.yml` (Run #2: 1,073 trains, 56 hazards, 1,213 static stops) and `snapshot_healthcheck.yml` (Run #1) live on GitHub Actions (`data-snapshots` commit `4f73e54`) and logged `LL-006` (regional stations & `Non Revenue` route labels) for Phase 2 `dim_station_scd2`.
  - [x] Phase 1.6 (Capture Window & Hazards Cadence — cross-model reviewed, see `docs/proposals/2026-12-19-pre-phase2-proposal.md`): widened `scheduled_ingest.yml` to 30 runs/day (`06:37`, every 30 min `07:07–18:37`, hourly `19:07–22:07`, `23:07` AEDT) to add a midday/evening off-peak control group; Sydney Trains every run, Live Traffic Hazards ~hourly via manifest-driven fail-open gate `src/ingestion/cadence.py` (`>= 45` min since last completed capture); removed duplicated `raw_properties_json` from hazards Parquet + ZSTD (`147.7 KB → 16.3 KB` on live payload, raw kept in `.geojson.gz`); added capture-completeness metric to `snapshot_healthcheck.yml`; `tests/test_pipeline.py` 20/20 passing; `ADR-002` §2.3/§2.4/§2.6/§3 and `PLAN.md` updated; logged `LL-009`, `LL-010`. **Open follow-ups**: re-measure weekday snapshot sizes; add `LICENSE` + data attribution + `README.md`; disable the schedule at the end of the capture window (~2027-02-16).
- **Immediate Priority (Phase 2)**:
  - [ ] Implement `src/quality/contracts.py` (validation rules + `--inject-anomalies` synthetic weather injector) and Bronze → Silver/Quarantine → Gold/SCD2 local DuckDB/PySpark pipelines.
  - [ ] Execute **Gemini 4 (`feat/impl-gemini`) vs. Claude Opus 5.5 (`feat/impl-claude`)** A/B Benchmark on `fabric/notebooks/02_silver_cleanse_quarantine.py` and populate `docs/BENCHMARK.md`.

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

**Every session (not only at phase end)**: before ending a session, the agent **overwrites** Section 7 (Session Handoff) — never appends to it — and keeps it to 10 lines or fewer: date, agent/model, branch, what was done, next step, open issues. History belongs in `docs/DEVLOG.md`, not in the handoff block.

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

# Capture cadence gate (prints true/false; used by scheduled_ingest.yml for ~hourly hazards)
python -m src.ingestion.cadence --bronze-root data/bronze --table-name raw_tfnsw_traffic_hazards --min-interval-minutes 45

# Run full test suite
pytest tests/test_pipeline.py -v

# Run local read-only FastMCP QA server (Phase 3+)
python mcp_server/server.py
```

---

## 7. Session Handoff (Overwritten at the End of Every Session — Max 10 Lines)
- **Date**: 2026-12-21 (AEDT)
- **Agent / Model**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Branch**: `docs/t3-entry-files-session-handoff` (from `main` @ `d06af87`). Five task branches are pushed; none is merged into `main`.
- **Done** (tasks from `docs/proposals/2026-12-21-handoff-to-code.md`, which is on the T1 branch): T1 Option A → `feat/t1-trains-cadence-gate` @ `25fa3dd`; T2 → `docs/t2-license-readme` @ `263cda2` plus the `data-snapshots` README @ `aba5351`; T3 → this branch; T6 → `docs/t6-apply-ll009-ll010-guardrails` @ `78d887c`; T7 step 1 (`ADR-003` `Proposed`, `requirements-dev.txt`) → `docs/t7-adr-003-engine-layout` @ `5b54244`.
- **Next**: Cross-model review of T1 and of `ADR-003` (Section 5.6); merge the five branches (pairwise merges were simulated clean). After T1 merges: confirm the next 3–4 scheduled runs, measure trains completeness for 24 h, refresh the capture table in `README.md`. Then T4, T5 (Spark tests need Python 3.13, not the 3.12 in the handoff), T7 steps 3–4.
- **Lead decisions (2026-12-21)**: T1 = Option A; T2 = MIT; T6 = both guardrails applied; T7 = PySpark + `delta-spark`. **Still to decide**: the local Spark environment (Docker Desktop, WSL2 or Codespaces) and the pending `LL-011` guardrail.
- **Open issues**: `ADR-003` smoke test not run (the lead's workstation has Java 11, no Docker, no WSL). Section 3 and `docs/DEVLOG.md` do not yet record T2, T3, T6, T7; `docs/PLAN.md` §3 does not list `CLAUDE.md` / `GEMINI.md`; Section 3 and `skills/fabric-adapter` still use `fabric/notebooks/` paths. TfNSW Acceptable Use Policy not read. No automated capture had landed on `data-snapshots` after `aba5351` by 23:33 UTC on 2026-12-20 — confirm the next one did.
