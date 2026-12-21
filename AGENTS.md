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
2. `docs/HANDOVER.md` (live state of every branch, review queue, execution queue, lead decisions and open issues — read in full)
3. `docs/PLAN.md` (frozen v1 architecture blueprint, schemas, and roadmap)
4. `skills/core-data-qa/SKILL.md` (80% platform-agnostic data engineering guardrails)
5. `skills/fabric-adapter/SKILL.md` (20% Microsoft Fabric & Power BI specifics)
6. `docs/LESSONS_LEARNED.md` (historical bugs & pitfalls — avoid repeating past mistakes)
7. `docs/DEVLOG.md` (completed phases and architectural trade-offs)

After reading, follow `docs/HANDOVER.md` §1: sync with git, compare the real state with the handover, decide whether you are reviewing or executing, and read the `docs/worklog/` record of any task you review or continue.

---

## 3. Current Project Status
- **Active Phase**: `Phase 2 — Medallion Transformations, Quarantine & AI A/B Benchmark`
- **Completed**:
  - [x] Phase 0: Finalised v1 `docs/PLAN.md`, `AGENTS.md`, `.gitignore`, `docs/BENCHMARK.md`, `skills/core-data-qa/SKILL.md`, and `skills/fabric-adapter/SKILL.md`.
  - [x] Phase 1: Initialised Git (`main` + orphan `data-snapshots`), pushed both branches to GitHub, scaffolded repository structure, `requirements.txt`, `.env.example`, `docs/ADR/ADR-001-utc-keys-and-snapshot-branch.md`, `docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md`, and `docs/LEARNING_GUIDE.md` (gitignored). Implemented `src/ingestion/` (`base_extractor.py`, `open_meteo_extractor.py`, `tfnsw_trains_extractor.py`, `tfnsw_hazards_extractor.py`), `.github/workflows/scheduled_ingest.yml`, and `tests/test_pipeline.py` (10/10 `pytest` passing + live Open-Meteo 3-year backfill 105,312 rows & incremental 288 rows verified). Configured `TFNSW_API_KEY` GitHub Secret, confirmed first green GitHub Actions `backfill` run landing Parquet snapshots onto `data-snapshots`, and closed Phase 1 self-improvement loop in `skills/core-data-qa/SKILL.md`.
  - [x] Phase 1.5 (Hardening): Remediated peer-review findings — added gzipped raw payload archiving (`_raw_payloads/*.gz`) for ephemeral TfNSW feeds and JSON run manifests (`_manifests/*.json` for `SUCCESS`/`EMPTY`/`FAILED`) in `base_extractor.py`; implemented weekly `tfnsw_static_stops_extractor.py` (`v1/gtfs/schedule/sydneytrains`); authored `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` (Haversine 45 km nearest-centroid corridor rule + peak 30-min cadence); upgraded `scheduled_ingest.yml` (11x/day off-`:00` peak TfNSW, 1x/day Open-Meteo, 1x/week Static GTFS); added daily `snapshot_healthcheck.yml`; aligned `docs/PLAN.md` (deferred `Service Alerts` to v2); expanded `tests/test_pipeline.py` to 14/14 passing; verified both `scheduled_ingest.yml` (Run #2: 1,073 trains, 56 hazards, 1,213 static stops) and `snapshot_healthcheck.yml` (Run #1) live on GitHub Actions (`data-snapshots` commit `4f73e54`) and logged `LL-006` (regional stations & `Non Revenue` route labels) for Phase 2 `dim_station_scd2`.
  - [x] Phase 1.6 (Capture Window & Hazards Cadence — cross-model reviewed, see `docs/proposals/2026-12-19-pre-phase2-proposal.md`): widened `scheduled_ingest.yml` to 30 runs/day (`06:37`, every 30 min `07:07–18:37`, hourly `19:07–22:07`, `23:07` AEDT) to add a midday/evening off-peak control group; Sydney Trains every run, Live Traffic Hazards ~hourly via manifest-driven fail-open gate `src/ingestion/cadence.py` (`>= 45` min since last completed capture); removed duplicated `raw_properties_json` from hazards Parquet + ZSTD (`147.7 KB → 16.3 KB` on live payload, raw kept in `.geojson.gz`); added capture-completeness metric to `snapshot_healthcheck.yml`; `tests/test_pipeline.py` 20/20 passing; `ADR-002` §2.3/§2.4/§2.6/§3 and `PLAN.md` updated; logged `LL-009`, `LL-010`. **Open follow-ups**: re-check weekday snapshot sizes in mid-January (first weekday measured 2026-12-21: `≈ 1.13×`, see `ADR-002` §3); add `LICENSE` + data attribution + `README.md`; disable the schedule at the end of the capture window (~2027-02-16).
- **In Review (not complete until the §5.6 gate and the delivery measurement pass)**:
  - [ ] Phase 1.7 (Trains Cadence Restoration — `docs/proposals/2026-12-21-handoff-to-code.md` T1 Option A, branch `feat/t1-trains-cadence-gate`): measured on `data-snapshots` that GitHub cron delivered only 20 of 30 slots/day (67%, median gap 56 min, 3 AM-peak snapshots instead of 5); `scheduled_ingest.yml` now oversamples at 59 cron slots/day and gates Sydney Trains on stored run manifests (`>= 20` min since last completed capture via `src/ingestion/cadence.py`, fail-open with a `::warning::` and a health-check upper bound; reconciliation slot and manual dispatch always capture); the gate runs on system `python3` before Python setup so a run with nothing due exits green without install or commit; `run_static_gtfs` dispatch default is now `false`; `tests/test_pipeline.py` 27/27 passing (trains gate simulation, real-timestamp regression, workflow cron and fail-open contracts); `ADR-002` §2.3/§2.4/§3 amended as `Proposed`, `PLAN.md` §2/§3 updated, `LL-011`–`LL-014` logged. Cross-model review R1 (Gemini 4 Neon) found 0 Must fix / 4 Should fix; the fixes are applied on the branch. **Pending**: re-check of the R1 fixes; confirm the first 3–4 scheduled runs after merge; measure trains completeness for 24 h (fallback to an external scheduler if `< ~80%` of 30/day); project-lead decision on the `LL-011`–`LL-013` guardrail proposals.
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

### 5.7 Work Record & Live Handover (Mandatory After Every Part of Work — Not Only at Phase End)
A *part* is any task, sub-task, review or decision round that ends with something to hand over: a commit, a pushed branch, a review, or a blocked state. Before reporting a part as done — and before ending any session — the agent:
1. **Writes a work record** in `docs/worklog/` using the template in `docs/worklog/README.md`: goal, starting evidence, steps with the commands that matter, files changed, decisions and rejected alternatives, verification evidence, what was **not** verified, how to review, how to continue, rollback. It must be complete enough for a different AI to review or continue the work without the chat history.
2. **Overwrites `docs/HANDOVER.md`** so that its state table, review queue, execution queue, lead decisions and open issues are true at that moment. It is a live document: correct it in place, do not append history to it.
3. **Refreshes Section 7** below (a pointer of 10 lines or fewer).

Rules for both documents: state the exact model ID and commit SHAs; never claim a check that was not run; write for a reader who has no access to the session. They are committed like any other change (diff shown, project lead approves) and are maintained on `main` as docs-only changes — directly or through a short-lived docs branch, as the lead prefers — so that `main` always describes every open branch. Phase-level history still belongs in `docs/DEVLOG.md`.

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

## 7. Session Handoff (Pointer — Refreshed With `docs/HANDOVER.md` — Max 10 Lines)
- **Full state and instructions**: `docs/HANDOVER.md` — read it in full and follow its §1. Step-by-step records: `docs/worklog/`.
- **Last updated**: 2026-12-21 11:55 AEDT — Claude Code, Claude Fable 5.2 (`claude-fable-5-2`), on `main`.
- **Headline**: Review R1 of T1 (Gemini 4 Neon: 0 Must fix, 4 Should fix, 5 Note) is done and its fixes are pushed on `feat/t1-trains-cadence-gate` @ `e24db44` (trains gate interval now 20 min; fail-open raises warnings). T1 waits for a short re-check of the fix commit (R1b), then the merge. R2 (`ADR-003`) and its smoke test remain open.
- **If you are a different model from Claude Fable 5.2**: do R1b first, then R2 (`docs/HANDOVER.md` §4). **Otherwise**: everything in the execution queue is blocked on R1b / the T1 merge or on lead decision D1.
