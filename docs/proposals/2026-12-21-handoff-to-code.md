# Handoff to Claude Code: Remaining Changes Before Phase 2

- **Written**: 2026-12-21 09:55 AEDT by Claude (chat session; cannot push)
- **Baseline**: `main` = `origin/main` = `d06af87` (Phase 1.6). `data-snapshots` = `2a73702`.
- **State**: Nothing has changed on `main` since Phase 1.6. Proposal items A5, B1–B7, C1–C4 in `docs/proposals/2026-12-19-pre-phase2-proposal.md` are all still open.
- **Read first**: `AGENTS.md`, the proposal above (§3, §4, §6), `docs/ADR/ADR-002-*.md`.

## Working rules for this handoff
1. One branch per task. Run `pytest tests/test_pipeline.py` (20 passing today). Show the diff and wait for approval before pushing.
2. Only T1 may touch `.github/workflows/` or `src/ingestion/`. Every other task is docs/config only.
3. `data-snapshots` receives an automated push roughly every hour: always `git pull --rebase` first and never touch `bronze/`.
4. T1, T8 and T9 need a cross-model review (`AGENTS.md` §5.6) before merge.
5. Verify external facts (licence terms, Fabric runtime versions) from the official pages, not from memory.
6. Housekeeping: delete the leftover file `.git/stale-maintenance-lock-2` (a renamed stale lock, safe to remove).

---

## 0. New evidence measured 2026-12-19 → 2026-12-21 (not yet in any doc)

Actual capture times on `data-snapshots` (Sydney time), schedule = 30 slots/day:

| Day | Runs | Times |
| :-- | --: | :-- |
| Sat 19 Dec (from 11:00) | 14 | 11:04 12:04 12:56 13:47 14:44 15:44 16:41 17:53 18:50 19:39 20:38 21:33 22:33 23:44 |
| Sun 20 Dec (full day) | 20 of 30 | 06:59 07:37 08:34 09:04 09:37 10:08 10:58 11:58 12:50 13:44 14:45 15:44 16:40 17:55 18:53 19:43 20:36 21:34 22:32 23:47 |
| Mon 21 Dec (to 09:50) | 4 | 07:02 07:57 08:50 09:48 |

- **GitHub cron delivers about one run per hour, not one per 30 minutes.** Sunday completeness 20/30 = 67%. Monday AM peak (07:00–09:30) got 3 snapshots instead of 5–6.
- All 90 run manifests are `SUCCESS`. Open-Meteo incremental ran on both reconciliation slots; Sunday static GTFS ran (11-file commit).
- Hazards gate works in production: 3 runs skipped hazards (3-file commits), 33 captured (gaps were mostly ≥ 45 min because of the dropped slots).
- First weekday sizes (Mon AM peak): trains Parquet 67–70 KB + `.pb.gz` 43–46 KB ≈ **113 KB/run** vs ≈ 100 KB on Saturday → weekday factor ≈ **1.15×** (ADR-002 §3 assumed 1.3–1.5×). Note this is Christmas week, so re-check in mid-January.
- Branch total: 10.1 MB / 272 files after 3 days ≈ 4 MB/day at the delivered cadence.
- **Analytical consequence**: with ~55-minute gaps, the ADR-002 §2.3 default filter `prediction_lead_minutes <= 15` will keep only a minority of trip-stop rows. Either the cadence is restored (T1) or the filter/limitation text must change.
- Not checked: results of the two `snapshot_healthcheck.yml` scheduled runs (expect a completeness warning at 67% < 70%).

---

## T1 `[Must — needs project-lead decision]` Restore an effective 30-minute trains cadence

Pick one option; A is recommended as the first attempt because it needs no new secret.

**Option A — oversample cron + gate trains on stored state (same pattern as hazards)**
- Cron (UTC), 59 slots/day:
  - `"37,52 19 * * *"`
  - `"7,22,37,52 20-23 * * *"`
  - `"7,22,37,52 0-7 * * *"`
  - `"7,37 8-11 * * *"`
  - `"7 12 * * *"` ← keep this string byte-for-byte; Open-Meteo and Sunday static GTFS are gated on it.
- Gate trains with the existing module: `python3 -m src.ingestion.cadence --bronze-root <snapshots>/bronze --table-name raw_tfnsw_train_trip_updates --min-interval-minutes 25` (fail-open, same as hazards). The `7 12 * * *` slot and `workflow_dispatch` always capture trains.
- Make skipped runs cheap: reorder steps to *checkout code → checkout data-snapshots → gate step* using the runner's system `python3` (`cadence.py` is stdlib-only), and put `Set up Python`, `pip install`, extract and commit behind `if:` on the gate output. A run where nothing is due exits green with no commit.
- Add tests for the trains table through the gate (the module is already table-agnostic) and a test that the reconciliation slot bypasses the gate if that logic moves into Python.
- **Caveat (hypothesis, not proven)**: it is not certain GitHub will deliver more runs when more slots are scheduled. Measure for 24 h after merge. If trains completeness stays below ~80% of 30/day, move to Option B.

**Option B — external scheduler calling `workflow_dispatch`**
- An external cron service calls `POST /repos/he-jinda/au-fabric-medallion-mcp/actions/workflows/scheduled_ingest.yml/dispatches` with a fine-grained token (Actions: write, this repo only). The project lead must create and store the token; never commit it.
- Add a dispatch input (e.g. `trigger_source: external`) so these runs behave like scheduled runs (hazards gate applies, no static GTFS, Open-Meteo only on the reconciliation call). Keep the GitHub cron as fallback.
- Most reliable; costs a third-party dependency and one secret outside GitHub.

**Option C — accept ~hourly**
- No code change. Rewrite ADR-002 §2.3/§3, `PLAN.md` §2 and the healthcheck expectations to an hourly cadence, and relax or re-justify the `prediction_lead_minutes <= 15` default.

**For any option**
- Change `run_static_gtfs` dispatch default to `false` (each manual run currently re-stores an identical ~100 KB static snapshot).
- Update `EXPECTED_*_PER_DAY` in `snapshot_healthcheck.yml` if the target changes.
- Docs: ADR-002 §2.3 (measured delivery table from §0), §3 (weekday factor 1.15×, actual MB/day), `PLAN.md` §2, `AGENTS.md` §3, `DEVLOG.md` entry, and a new `LL-011` ("nominal schedule ≠ delivered schedule: measured 67%; verify delivery before designing analysis around a cadence") with a guardrail proposal.
- After push: confirm the next 3–4 scheduled runs on GitHub Actions and the resulting commits.

## T2 `[Must — needs licence choice]` Proposal A5: LICENSE, README, data attribution
- Project lead chooses the code licence (MIT / Apache-2.0 / none).
- Read current terms first: `https://opendata.transport.nsw.gov.au/data-licence`, `https://open-meteo.com/en/licence`, `https://open-meteo.com/en/terms`. Stop and report if they differ from: both CC BY 4.0; Open-Meteo free API is non-commercial only.
- `main`: add `LICENSE`; add `README.md` (business question, Mermaid architecture diagram, current phase, capture schedule **as actually delivered**, local commands, and a "Data Sources & Licences" section that separates the code licence from third-party data licences, states that data was transformed (parsed to Parquet, audit columns added, raw payloads kept as `.gz`), and disclaims endorsement).
- `data-snapshots`: update its `README.md` with the same attribution (README only).

## T3 `[Should]` Proposal B6: entry files + Session Handoff
- `CLAUDE.md` containing `@AGENTS.md`; `GEMINI.md` pointing to `AGENTS.md`. No rules in either file.
- `AGENTS.md`: add a "Session Handoff" block, max 10 lines, **overwritten** at the end of every session: date, agent/model, branch, what was done, next step, open issues. Add the rule to §5.

## T4 `[Should]` Proposal B7: doc hygiene + skill restructure (two skills, not three)
- `AGENTS.md` §4: replace duplicated guardrail text with links to `skills/core-data-qa/SKILL.md` §1.
- `AGENTS.md` §2: mandatory reading = `AGENTS.md`, `PLAN.md`, the two skills; `DEVLOG.md` latest phase only; `LESSONS_LEARNED.md` on demand.
- `AGENTS.md` §5.5: state that `LEARNING_GUIDE.md` is gitignored and is updated only by sessions running on the lead's local machine.
- `skills/core-data-qa/SKILL.md`: remove project-specific paths/flags (`src/quality/contracts.py`, `--inject-anomalies`, etc.) and word them generically. Keep every rule. Merge duplicates while there.
- Rename `skills/fabric-adapter` → `skills/project-sydney-fabric` (update frontmatter `name`). Add a note in its §2 that merge keys and quarantine rules will point to `src/quality/contracts.py` once it exists (T7).
- Update paths in `AGENTS.md`, `docs/PLAN.md`, `docs/BENCHMARK.md`. Leave `DEVLOG`, ADRs and `LESSONS_LEARNED` history unchanged.

## T5 `[Should]` Proposal B4: CI + lint
- `.github/workflows/ci_tests.yml`: on push/PR to `main` only (never `data-snapshots`); Python 3.12; `pip install -r requirements.txt`; `pytest`; `ruff check`.
- `pyproject.toml` with ruff config. Reformat existing code in a **separate commit** and re-run tests. Pre-commit is optional.
- This is the only non-T1 task allowed to add a workflow file; do not edit the two existing workflows.

## T6 `[Decision]` Pending guardrail approvals
- `LL-009` (store each raw payload once per layer; measure size per column before optimising) and `LL-010` (scheduling decisions from persisted run state, fail-open) each carry a proposed `core-data-qa` guardrail marked "pending approval". Ask the project lead, then apply or drop.

## T7 `[Must before the A/B branches — needs engine confirmation]` Proposal B1, B2, B5, B3
1. **ADR-003 engine + layout** (B1, B2): recommended PySpark + `delta-spark` for Silver/Gold, pinned to the target Fabric runtime's Spark/Delta versions (look them up); DuckDB only for the read-only MCP QA server; state plainly that Spark is chosen for Fabric alignment and skill demonstration, not data volume. Local dev via Dev Container (first choice) or WSL2 — no native Windows Spark; a 10-line smoke test must pass before any pipeline code. Layout: thin `<Name>.Notebook/` wrappers over `src/`, PBIP + TMDL for Power BI, `fabric-cicd` as the deployment option. Update `PLAN.md` §3 tree and the deliverable path in `BENCHMARK.md` (currently `fabric/notebooks/02_silver_cleanse_quarantine.py`).
2. **`requirements-dev.txt`** (B5): pyspark, delta-spark, ruff. `requirements.txt` stays as is — the scheduled ingest installs it every run.
3. **`src/quality/contracts.py` skeleton** (B3): rule IDs and bounds from the project skill §2, merge keys, corridor centroids, `MAX_CORRIDOR_DISTANCE_KM`, T-line pattern `^T[1-9]$`, and public entry-point signatures. This becomes the single source of truth; markdown links to it.
4. **Frozen acceptance tests** (B3): black-box against the public contract only. One model writes positive contract/schema/MERGE tests, the other writes adversarial tests (duplicate keys, out-of-order timestamps, NULLs, poison rows, and the `LL-007` / `LL-008` regressions). Fixture < 500 KB from a pinned `data-snapshots` commit; it must include hazards files from **before and after** 2026-12-19 (the older ones carry `raw_properties_json`). Project lead may hold 2–3 hidden tests. Record exact model IDs and runs per arm in `BENCHMARK.md`. Freeze on `main`, then open `feat/impl-gemini` and `feat/impl-claude` from that commit.

## T8 `[Later — Phase 2–3]`
- C1: `weather_source` column, `MERGE` precedence archive > forecast, re-pull the capture window from the Archive API after it closes.
- C2: ADR for the `data-snapshots` → OneLake load path, pinned to a commit SHA.
- C3: FinOps rules in the project skill (pause capacity; start any time-limited trial only when Phase 3 is ready).
- C4: portfolio framing — "correlation", sample sizes, `prediction_lead_minutes` limitation, quarantine statistics, capture completeness.
- ~2027-02-16: disable both scheduled workflows and freeze `data-snapshots`.

---

## Decisions required from the project lead
1. T1: Option A, B or C.
2. T2: code licence.
3. T7: confirm PySpark + `delta-spark`.
4. T6: approve or drop the `LL-009` / `LL-010` guardrails.

## Suggested order
T1 → T2 → T3 + T4 (one docs branch each) → T5 → T6 → T7. T3–T6 need no decisions and can proceed while T1/T2/T7 wait.
