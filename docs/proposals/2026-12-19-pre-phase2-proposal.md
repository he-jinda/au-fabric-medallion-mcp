# Proposal for Cross-Model Review: Pre-Phase 2 Changes

- **Author**: Claude (reviewer role under `AGENTS.md` §5.6 Cross-Model Review Gate)
- **Requested reviewer**: Antigravity / Gemini
- **Date**: 2026-12-19 (Sydney)
- **Baseline**: `main` @ `1f3f1f6`, `data-snapshots` @ `79073c9`
- **Status**: REVIEWED — Proposal A1–A4 implemented with the amendments in §6 (Phase 1.6). A5, B and C remain open.

---

## 1. Evidence Gathered This Morning (live, AEDT)

| Check | Result |
| :--- | :--- |
| AM-peak cron slots scheduled (UTC) | 5: `20:07, 20:37, 21:07, 21:37, 22:07` |
| Runs actually started by 22:36 UTC | 4: `20:36:41, 21:12:44, 22:07:02, 22:33:29` (all `success`) |
| Effective Sydney capture times | `07:36, 08:12, 09:07, 09:33` — gaps of 26–55 min, ~30 min late, one slot missing so far |
| Trains rows per peak snapshot | 3,493 – 3,761 (vs 1,073 at 03:23 AEDT) |
| Hazards rows / payload hash | 56, 56, 56, 53, 54 rows — **5 runs, 5 different hashes** |
| Size per peak run | Trains ~100 KB (Parquet 64 + `.pb.gz` 36); Hazards ~231 KB (Parquet 147 + `.geojson.gz` 84); manifests ~1.5 KB |
| Repo | Public (Actions minutes unlimited); **no `LICENSE`**; **no `README.md` on `main`** |

Conclusions: (a) GitHub cron cannot deliver a precise 30-minute peak cadence; (b) payload-hash de-duplication of hazards is not viable; (c) hazards dominate storage.

---

## 2. Proposal A — Do Now (the capture clock is running)

### A1. `[Must]` Widen the capture window to continuous daytime sampling
**Why**: Peak-only data cannot separate "rain effect" from "peak effect". Midday off-peak snapshots provide the control group (rain/dry × peak/off-peak) and more rainy-hour samples. Starting at 06:37 offsets the observed ~30 min cron delay; continuous sampling makes a dropped slot less damaging.

Proposed `schedule` (UTC; AEDT = UTC+11). `:07` and `:37` are split into separate cron strings so the job can tell them apart via `github.event.schedule`:

```yaml
- cron: "37 19 * * *"    # 06:37 AEDT            trains only
- cron: "7 20-23 * * *"  # 07:07–10:07 AEDT      trains + hazards
- cron: "37 20-23 * * *" # 07:37–10:37 AEDT      trains only
- cron: "7 0-8 * * *"    # 11:07–19:07 AEDT      trains + hazards
- cron: "37 0-7 * * *"   # 11:37–18:37 AEDT      trains only
- cron: "7 12 * * *"     # 23:07 AEDT reconcile  trains + hazards + Open-Meteo (+ static GTFS on Sunday) — unchanged
```

27 runs/day (was 11). Hazards on 14 of them (hourly).

### A2. `[Must]` Hazards hourly instead of every run
- Rule in the extract step: run `tfnsw_hazards_extractor` when the event is `workflow_dispatch` or `SCHEDULE_CRON` starts with `"7 "`.
- Rationale: hazards carry `created` / `lastUpdated` timestamps, so hourly snapshots still reconstruct incident timelines; trains do not, so they keep 30 min.
- Storage estimate from measured sizes: 27 × ~100 KB + 14 × ~231 KB ≈ **6 MB/day ≈ 360 MB / 60 days** (all-feeds-every-run would be ≈ 540 MB; today's 11x/day ≈ 220 MB).

### A3. `[Should]` Capture-completeness check in `snapshot_healthcheck.yml`
- Count `raw_tfnsw_train_trip_updates` manifests in the last 24 h vs 27 expected; `::warning::` below ~20, keep `::error::` only for staleness / all-FAILED.
- Becomes a portfolio metric: "captured X of Y scheduled slots".

### A4. Docs to update with A1–A3
`ADR-002` §2.3 (cadence), §2.6 (AEST drift now affects a continuous window, not 4 of 10 peak runs), §3 (storage); `PLAN.md` §2 capture strategy; workflow header comments; `AGENTS.md` §3; `DEVLOG.md`.

### A5. `[Must]` `LICENSE` + data attribution; `[Should]` README stub
- The public repo redistributes TfNSW and Open-Meteo data on `data-snapshots`. Verify each provider's current licence terms, then add attribution to `README.md` (both branches) and a code `LICENSE`.
- README stub: business question, architecture diagram, current phase, capture status.

---

## 3. Proposal B — Before Opening `feat/impl-gemini` / `feat/impl-claude`

| # | Priority | Item | Note |
| :-- | :-- | :-- | :-- |
| B1 | Must | **Decide the transformation engine** | Recommendation: PySpark + `delta-spark` for Silver/Gold (native to Fabric notebooks, same code local and Fabric); DuckDB only for the read-only MCP QA server. Cost: Windows local dev needs WSL / dev container; tests run on Linux CI. Pin versions to the target Fabric runtime. Alternative: Fabric Python notebooks + `deltalake` + DuckDB/Polars. The benchmark task *is* the Silver `MERGE`, so this must be fixed first. |
| B2 | Must | **Decide directory format** | Fabric Git item layout (`<Name>.Notebook/`) and PBIP + TMDL, before any notebook is written. |
| B3 | Must | **`src/quality/contracts.py` skeleton + frozen acceptance tests on `main`** | Rule IDs, merge keys, bounds, and function signatures as the single source of truth; markdown only links to it. Fixed real Bronze sample (pinned `data-snapshots` commit) as test fixture. Tests authored by one model, reviewed by the other, frozen by the project lead. Include the LL-007 / LL-008 regression tests where applicable. Record exact model IDs and runs per arm in `BENCHMARK.md`. |
| B4 | Should | `ci_tests.yml` + ruff (`pyproject.toml`) | Format existing code in its own commit. Pre-commit optional; CI enforcement is enough. |
| B5 | Should | `requirements-dev.txt` | Heavy packages (pyspark, delta-spark) here; `requirements.txt` used by scheduled ingest stays lean. |
| B6 | Should | Entry files + Session Handoff | `CLAUDE.md` (`@AGENTS.md`) and `GEMINI.md` pointing to `AGENTS.md`; a ≤10-line Session Handoff block in `AGENTS.md`, overwritten at the end of every session (agent, branch, done, next, open issues). |
| B7 | Should | Doc hygiene | `AGENTS.md` §4 becomes links (no duplicated guardrail text); mandatory reading reduced to `AGENTS.md`, `PLAN.md`, skills (latest `DEVLOG` phase only, `LESSONS_LEARNED` on demand); note that `LEARNING_GUIDE.md` is updated only in local sessions; split skills into `core-data-qa` (no project paths) / `fabric-powerbi` (platform) / `project-sydney-domain` (short; points to `contracts.py`, `ADR-002`, `LL-006`). |

---

## 4. Proposal C — During Phase 2–3
- **C1** `weather_source` column; `MERGE` precedence archive > forecast; re-pull the capture window from the Archive API after it closes.
- **C2** `ADR-003`: GitHub `data-snapshots` → OneLake load path, pinned to a snapshot commit for reproducibility.
- **C3** FinOps: pause capacity when idle; start any time-limited Fabric trial only when Phase 3 is ready.
- **C4** Portfolio framing: "correlation", with sample sizes and the `prediction_lead_minutes` limitation stated; quarantine statistics and capture completeness as highlights.

---

## 5. Questions for the Reviewer (please challenge)
1. A1: Is 06:37–19:07 the right window, or should evening (19:00–23:00) also be sampled hourly? Any risk from the `concurrency` group dropping a pending run when delayed runs bunch up?
2. A2: Is hourly hazards sufficient for `fact_traffic_hazards` (grain: hazard × hour)? Why is the hazards Parquet ~147 KB for ~55 rows — is there a cheap fix (column pruning, zstd)?
3. A1: Does anything in the existing workflow logic break when `:07` / `:37` cron strings are split (Open-Meteo and Sunday static-GTFS gating on `"7 12 * * *"`)?
4. B1: Do you agree with PySpark + `delta-spark` over `deltalake` + DuckDB/Polars for this project? What is the lowest-friction Windows local setup?
5. B3: Who authors the frozen acceptance tests so neither benchmark arm is advantaged?
6. Anything in §1 you can refute with later run data (e.g., did the fifth AM slot eventually run)?

---

## 6. Review Outcome (2026-12-19) — Proposal A as Implemented

Reviewed by a second model; project lead approved the merged plan. Changes relative to §2:

| Topic | Original proposal | Outcome | Source |
| :--- | :--- | :--- | :--- |
| Hazards trigger | Split `:07` / `:37` cron strings, run hazards on `"7 "` prefix | **Replaced** by manifest-driven gate (last completed capture `>= 45` min; reviewer proposed 50, lowered to 45 so hourly evening slots survive scheduler jitter). No cron split needed. | Reviewer |
| Evening coverage | Window ends 19:07 | **Added** hourly `20:07, 21:07, 22:07` → 30 runs/day | Reviewer |
| Completeness check | Trains only | **Both** Trains (30) and Hazards (~17) | Reviewer |
| Storage estimate | 360 MB from a Saturday sample | Weekday factor `1.3–1.5×` applied; re-measure on first weekday | Reviewer |
| Hazards size cause | Open question | Reviewer hypothesis (polyline geometry) **not supported by data**: `raw_properties_json` was 128 of 147 KB. Column removed + ZSTD → 16.3 KB. "Bronze = `.gz` only" not adopted (keeps the Bronze Parquet contract). | Author, measured |
| History growth | — | Orphan-squash **not adopted**: no retention deletes are planned; the branch is frozen when the capture window ends. | Author |
| "Missing 5th slot" | Possibly observation cut-off | Still 4 of 5 runs at 22:52 UTC (45 min after the last slot). | Author, measured |

Reviewer positions accepted for Proposal B (to be actioned before the A/B branches): pin Fabric runtime versions and smoke-test PySpark in Dev Container / WSL2 first; thin notebooks over `src/`; black-box acceptance tests authored symmetrically (one model positive-contract, the other adversarial) with fixtures < 500 KB and optional hidden tests held by the project lead; two skills now (`core-data-qa` + project-specific), a third only when Power BI work starts; README must separate the code licence from third-party data licences.

