# Work Record — T1 Review: Cross-Model Review of Trains Cadence Gate (Option A)

- **Date**: 2026-12-21 (AEDT)
- **Reviewer**: Google Antigravity — Gemini 4 Neon (High)
- **Author reviewed**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`) — distinct model family, eligible under `AGENTS.md` §5.6
- **Task source**: `docs/HANDOVER.md` §4 item R1; `docs/worklog/2026-12-21-T1-trains-cadence-gate.md`
- **Branch / base / commit reviewed**: `origin/feat/t1-trains-cadence-gate` @ `25fa3dd` (cut from `main` @ `d06af87`); compared against current `main` @ `f1f39f8` and `origin/data-snapshots` @ `324e8e5` (plus baseline `2a73702`)
- **Status**: Review completed on `main` (author's branch untouched). **Verdict: 0 Must fix, 4 Should fix, 5 Note.** Committed and pushed to `main` on 2026-12-21 by Claude Code (`claude-fable-5-2`) on the reviewer's behalf, with the project lead's approval; only this status line was changed, the findings are the reviewer's text.

---

## 1. Goal and scope
Perform an independent cross-model review (`AGENTS.md` §5.6) of T1 (`feat/t1-trains-cadence-gate` @ `25fa3dd`): verify every question in the author's review checklist (`docs/worklog/2026-12-21-T1-trains-cadence-gate.md` §8), probe every weakness in §7 ("Not verified"), validate claims and thresholds against live manifests exported from `origin/data-snapshots` via `git archive`, and check compatibility with current `main` (`f1f39f8`).

Out of scope: modifying `feat/t1-trains-cadence-gate`, merging, pushing, or reviewing R2 (`ADR-003`).

---

## 2. Starting state and evidence
Verified on `main` after `git fetch origin --prune`:
- `main` = `origin/main` = `f1f39f8` (contains Phase 1.6 + T2 + T3 + T6 + handover protocol).
- `origin/feat/t1-trains-cadence-gate` = `25fa3dd` (9 files changed, `+461 / -68` vs `main` @ `d06af87`; single commit).
- `origin/data-snapshots` = `324e8e5` (1 newer automated capture after `2a73702`: `2026-12-20T23:43:45Z`, 6 files).
- Live delivery re-measured from `origin/data-snapshots` exports:
  - At `2a73702` (author baseline): 90 manifests (all `SUCCESS`: trains 44, hazards 41, static stops 3, Open-Meteo 2); Sun 20 Dec **20/30 (67%)**; 40 intra-day gaps (< 4 h) with median **55.7 min**, min **26.64 min**, max **75.0 min**, `<= 35 min` = 4; AM peak (07:00–09:30 AEDT) = 3 captures on all 3 mornings; branch total **10.141 MiB** / 272 files. Matches author's §2 figures.
  - At `324e8e5` (latest): 92 manifests (all `SUCCESS`); Mon 21 Dec added a 5th run at `10:43` AEDT (another **55.3 min** gap after `09:48`); 41 intra-day gaps with median **55.4 min**, min **26.64 min**, max **75.0 min**; Mon trains file sizes `107.5–113.2 KiB` (`~110–116 kB` decimal); branch total **10.351 MiB** / 278 files. Confirms the hourly delivery problem is ongoing.

---

## 3. Steps performed
1. Synced remote refs (`git fetch origin --prune`) and verified `main`, `origin/feat/t1-trains-cadence-gate`, and `origin/data-snapshots` against `docs/HANDOVER.md` §3.
2. Read all mandatory onboarding documents (`AGENTS.md`, `docs/HANDOVER.md`, `docs/PLAN.md`, `skills/core-data-qa/SKILL.md`, `skills/fabric-adapter/SKILL.md`, `docs/LESSONS_LEARNED.md`, `docs/DEVLOG.md`), `docs/worklog/README.md`, `src/ingestion/cadence.py`, and `docs/worklog/2026-12-21-T1-trains-cadence-gate.md`.
3. Inspected the full diff (`git diff main...origin/feat/t1-trains-cadence-gate`) and read the full text of `.github/workflows/scheduled_ingest.yml`, `.github/workflows/snapshot_healthcheck.yml`, `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md`, and `docs/proposals/2026-12-21-handoff-to-code.md` from `origin/feat/t1-trains-cadence-gate`.
4. Exported `origin/feat/t1-trains-cadence-gate`, `2a73702` (`bronze/_manifests`), and `origin/data-snapshots` @ `324e8e5` (`bronze/_manifests`) via `git archive` to an external scratch directory (never checking out `data-snapshots` or touching `bronze/`).
5. Executed `pytest` on the exported T1 test suite, ran `python -S -m src.ingestion.cadence` (no site-packages) against real `324e8e5` manifests, ran read-only 3-way `git merge-tree` against current `main` (`f1f39f8`), re-computed all delivery statistics and threshold sensitivities on real gaps, and ran a 500-day Monte Carlo jitter simulation comparing `25`, `24`, `22`, and `20` minute gate intervals.
6. Attempted `bash -n` via Git for Windows `bash.exe` on extracted workflow `run:` blocks; blocked by Windows sandbox `msys-2.0.dll` (`0xC0000022`, `LL-001`) — documented explicitly in §7 below.
7. Wrote this review record and prepared updates to `docs/HANDOVER.md` and `AGENTS.md` §7 for project lead review before commit.

---

## 4. Files changed (on `main`, docs only — uncommitted pending approval)
| File | Change | Why |
| :-- | :-- | :-- |
| `docs/worklog/2026-12-21-T1-review-gemini-4-neon.md` | Added | T1 cross-model review record (`AGENTS.md` §5.6, §5.7) |
| `docs/HANDOVER.md` | Updated header, §4, §7, §8, §9 | Record R1 verdict, update lead decisions, record `GEMINI.md` check, index review record |
| `AGENTS.md` | Refreshed §7 Session Handoff pointer | Mandatory sync with `docs/HANDOVER.md` (`AGENTS.md` §5.7) |

---

## 5. Review Findings (Must fix / Should fix / Note)

### Must fix
None. No fail-closed path, secret leak, branch-hygiene violation, or merge conflict was found. Every failure path in `scheduled_ingest.yml` (`gate` CLI error, `gate` step crash via `continue-on-error: true`, empty output, `extract` skipped before the final failure step) fails open or skips cleanly as designed. `RECONCILE_CRON` (`"7 12 * * *"`) is byte-identical to the last cron entry and always forces Trains (and therefore `ANY_DUE=true`, protecting daily Open-Meteo and Sunday Static GTFS).

### Should fix

#### SF-1: Silent fail-open storm has no alert in either workflow
- **Location**: `.github/workflows/scheduled_ingest.yml` lines 95–105 & 180–218; `.github/workflows/snapshot_healthcheck.yml` lines 134–145
- **Evidence**: `id: gate` sets `continue-on-error: true` so a gate crash fails open and captures. However, if `python3` or `src.ingestion.cadence` breaks permanently on the runner, all 59 runs/day will silently capture (~10 MB/day, ~600 MB over 60 days) while `scheduled_ingest.yml` still exits **green** (no warning emitted on `steps.gate.outcome != 'success'`), and `snapshot_healthcheck.yml` only warns when `pct < 70%` — it has no upper-bound completeness warning (59/30 = 197% exits green with zero warnings).
- **Suggested fix**:
  1. In `scheduled_ingest.yml` (inside `extract` or a tiny check step), emit `::warning::Cadence gate did not succeed (outcome=${GATE_OUTCOME}); failing open to capture.` whenever `steps.gate.outcome != 'success'` or `${RUN_TRAINS}` / `${RUN_HAZARDS}` is empty.
  2. In `snapshot_healthcheck.yml`, add an upper-bound warning (e.g., `MAX_COMPLETENESS_PCT="135"`, warning when `pct > 135%`, i.e., > 40 trains/day or > 23 hazards/day) so a stuck-open gate is caught within 24 h.

#### SF-2: `TRAINS_MIN_INTERVAL_MINUTES = 25` leaves an 8-second cold-cache margin and increases `> 35 min` gaps under jitter
- **Location**: `.github/workflows/scheduled_ingest.yml` line 102; `tests/test_pipeline.py` line 482 (in T1); `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` line 74
- **Evidence**:
  - On `origin/data-snapshots` @ `324e8e5`, the shortest observed gap is `26.64 min` (`2026-12-18T22:07:27Z -> 22:34:06Z`). Because `gate` now runs *before* `setup-python` and `pip install`, a cold pip cache (`~90 s` gate-to-manifest offset) reduces the margin at `25 min` to `26.64 - 1.50 - 25.00 = 0.14 min` (~8 seconds).
  - Under a 500-day Monte Carlo simulation of the 50 daytime 15-minute slots (`offset = 45 s`), on-time delivery (`0%` drop, `0–2 m` jitter) gives an identical **25.0 captures/daytime** (`0` gaps `> 35 m`, `0` gaps `< 20 m`) for `25`, `24`, `22`, and `20 min`. Under moderate jitter (`20%` drop, `0–12 m` jitter), `25 → 22 min` improves captures from `20.3 → 21.9`/daytime and cuts `> 35 m` gaps from `9.3 → 7.5` (`-19%`) with `0.0` gaps `< 20 m`; under heavy jitter (`33%` drop, `0–30 m` jitter), `25 → 22 min` moves `17.7 → 18.9`/daytime (`> 35 m` gaps `10.5 → 9.7`), costing only ~1–2 extra captures/day (~150–200 KB/day, ~10 MB over 60 days).
- **Suggested fix**: Lower `TRAINS_MIN_INTERVAL_MINUTES` from `"25"` to `"22"` (still strictly inside `(15, 30)` so on-time delivery collapses 15-min slots to exact 30-min captures, while adding >3 min cold-cache buffer and materially reducing long gaps under jitter). Update the constant in `tests/test_pipeline.py` and `ADR-002` §2.3 to match.

#### SF-3: `ADR-002` §2.6 (`AEST Cadence Drift`) contradicts T1's evening schedule
- **Location**: `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` lines 105–109
- **Evidence**: §2.6 still reads *"the 30-minute window becomes `05:37 → 17:37` AEST and the hourly evening runs `18:07 → 22:07` AEST... PM Peak (`16:30–19:00`) is covered at 30 minutes until `18:07`; there is no `18:37` run, the next is `19:07`."* Under T1, evening cron is `7,37 8-11 * * *` (every 30 minutes: `19:07 → 22:37` AEDT = `18:07 → 21:37` AEST), so in AEST there **is** an `18:37` slot (`08:37` UTC) and PM Peak (`16:30–19:00`) is covered at 30 minutes through `18:37` (the 15-min oversampled window shifts to `05:37 → 17:52` AEST and the 30-min evening window to `18:07 → 21:37` AEST, with reconciliation at `22:07` AEST).
- **Suggested fix**: Update `ADR-002` §2.6 to match the 59-slot schedule (`05:37 → 17:52` AEST every 15 min oversampled; `18:07 → 21:37` AEST every 30 min; `22:07` AEST reconciliation — PM Peak stays covered at 30 min in AEST).

#### SF-4: Stale `"pending LL-010 guardrail"` wording in `docs/LESSONS_LEARNED.md` after T6 merged into `main`
- **Location**: `docs/LESSONS_LEARNED.md` line 111 (on `feat/t1-trains-cadence-gate`)
- **Evidence**: T1 was cut from `d06af87` before T6 (`a52fb99`) merged `LL-009`/`LL-010` into `main`. `LL-011` on T1 still says *"overlaps the pending `LL-010` guardrail — merge the two into one rule when applied"*, whereas on `main` `LL-010` is already applied in `skills/core-data-qa/SKILL.md` §1. (`git merge-tree` confirms no Git conflict, only stale prose after merge.)
- **Suggested fix**: Change `"the pending LL-010 guardrail"` to `"the applied LL-010 rule in skills/core-data-qa/SKILL.md §1"` either on T1 before merge or immediately post-merge.

### Note

- **N-1 (`snapshot_healthcheck.yml` lines 115, 129)**: Comment line 115 (`vs scheduled slots`) and stdout header line 129 (`=== Capture Completeness (Completed vs Scheduled) ===`) still use pre-T1 "Scheduled" phrasing despite lines 36–40 renaming them to "capture targets". Easy polish alongside SF-1.
- **N-2 (`scheduled_ingest.yml` lines 58, 63–65, 193, 225 — `RECONCILE_CRON` & `concurrency`)**: Open-Meteo `incremental` and weekly Sunday Static GTFS still rely on a single un-oversampled `7 12 * * *` cron trigger (`SCHEDULE_CRON == RECONCILE_CRON`), rather than manifest-driven state (`LL-010`). Real data shows both days so far delivered `7 12 * * *` ~38–40 min late (`12:44:29Z`, `12:46:54Z`). Open-Meteo `past_days=2` tolerates a 1-day drop, whereas a dropped Sunday slot delays Static GTFS by 7 days. Separately, under `concurrency: { cancel-in-progress: false }`, a burst of ≥3 runs inside ~40 s replaces the pending run; for normal daytime slots this is benign (a skipped run takes ~10 s), and only a simultaneous `workflow_dispatch` colliding with a late `11:37` + queued `12:07` could cancel the pending reconciliation run (very low probability given the 7.5 h quiet window after `12:07` UTC). Acceptable for T1's scope; worth keeping in mind if a Sunday Static GTFS run is ever missed.
- **N-3 (`tests/test_pipeline.py` lines 589–620)**: The workflow contract test checks cron slots, `RECONCILE_CRON`, interval bounds, and step ordering, but does not assert that the final `Fail job if any extractor recorded a FAILED status` step keeps `steps.gate.outputs.any_due != 'false'`. Adding that 1-line assertion would prevent a future edit from making every skipped run fail CI (`'' != '0'`).
- **N-4 (`ADR-002` §3 line 120 vs line 121 — binary vs decimal KB/MB)**: File sizes (`67–70 KB`, `113 KB`) were computed with decimal `1000` bytes/kB (`65.1–68.5 KiB` binary), while branch total (`10.141 MB`) used binary `1048576` bytes/MiB. Harmless (~2.4% difference), noted for numerical traceability.
- **N-5 (`AGENTS.md` §3 line 28 on T1 & evening 30-min cadence Q4)**: T1's Phase 1.6 follow-up still mentions `add LICENSE + data attribution + README.md` (already merged in T2 and tracked for cleanup in `HANDOVER.md` §6 E3). Allowing up-to-30-min evening captures (`7,37 8-11 * * *`) is a good trade-off: at most ~4 extra captures/day (~0.45 MB/day, ~27 MB over 60 days) to keep one flat gate rule and guarantee ≥ hourly evening control-group data at ~67% delivery.

---

## 6. Verification evidence
All commands executed on 2026-12-21 from `D:\Projects\au-fabric-medallion-mcp` on `main` @ `f1f39f8` (author branch untouched; `data-snapshots` exported via `git archive` to scratch directory):

1. **Remote sync & branch inspection**:
   - `git fetch origin --prune` → exit 0 (`main` = `origin/main` = `f1f39f8`, `origin/feat/t1-trains-cadence-gate` = `25fa3dd`, `origin/data-snapshots` = `324e8e5`).
2. **Diff inspection**:
   - `git diff --stat main...origin/feat/t1-trains-cadence-gate` → 9 files, `+461 / -68`; `git diff` inspected in full across all 9 files.
3. **Unit & contract test suite on exported T1 archive**:
   - `.venv\Scripts\python.exe -m pytest <scratch>\t1_code\tests\test_pipeline.py -v --rootdir=<scratch>\t1_code` → **25 passed in 1.08s**.
4. **Stdlib-only execution of `cadence.py` against live `324e8e5` manifests**:
   - `python -S -m src.ingestion.cadence --bronze-root <scratch>\snap_latest\bronze --table-name raw_tfnsw_train_trip_updates --min-interval-minutes 25` → `rc=0`, stdout `'true'`, stderr `last completed capture 31.7 min ago >= 25 min interval`.
   - Same command for `raw_tfnsw_traffic_hazards` (`45` min) → `rc=0`, stdout `'false'`, stderr `last completed capture 31.7 min ago < 45 min interval`.
   - Confirmed `src/__init__.py` (1 line) and `src/ingestion/__init__.py` (1 line) import zero third-party packages, proving `cadence.py` runs cleanly with no `site-packages`.
5. **Independent re-measurement of real `origin/data-snapshots` delivery & sizes**:
   - Exported `2a73702` and `324e8e5` via `git archive` and ran `<scratch>\verify_t1.py` → confirmed all author figures at `2a73702` (90 manifests, 20/30 Sun, median 55.7 m, min 26.64 m, max 75.0 m, 10.141 MiB / 272 files) and measured latest `324e8e5` (92 manifests, Mon 21 Dec 5th run at `10:43` AEDT, median 55.4 m, min 26.64 m, 10.351 MiB / 278 files; 0 of 41 real gaps skipped at `25 m` for `40s`/`60s`/`90s` offsets).
6. **Monte Carlo jitter sensitivity (`verify` inline script, 500 trials per scenario)**:
   - Quantified `25` vs `24` vs `22` vs `20` min intervals across 0%, 20%, and 33% drop rates (results in SF-2).
7. **Read-only 3-way merge check against `main` @ `f1f39f8`**:
   - `git merge-tree $(git merge-base main origin/feat/t1-trains-cadence-gate) main origin/feat/t1-trains-cadence-gate` → 0 real Git conflict markers (`<<<<<<<` absent); `AGENTS.md`, `docs/LESSONS_LEARNED.md`, and `docs/PLAN.md` changed on both sides without overlapping hunks.
8. **`GEMINI.md` import check (`HANDOVER.md` §8)**:
   - Confirmed in this Antigravity session that `AGENTS.md` was loaded directly into `<user_rules>` and `GEMINI.md` (`@./AGENTS.md`, `@./docs/HANDOVER.md`) was loaded with paths resolved, though `docs/HANDOVER.md` was not auto-inlined and had to be read explicitly via `read_file` (as `AGENTS.md` §2 directs).

---

## 7. Not verified / information gaps & assumptions made during review
1. **No live GitHub Actions execution**: `scheduled_ingest.yml` on `feat/t1-trains-cadence-gate` has never run on GitHub's `ubuntu-latest` runner. System `python3` behavior, exact cold/warm `setup-python` + `pip install` gate-to-manifest latency, and GitHub expression evaluation (`steps.gate.outputs.any_due != 'false'`) were assessed by static analysis and prior Phase 1.5/1.6 timings, not live runner execution.
2. **No local `bash -n` or live bash dry-run by this reviewer**: Executing `C:\Program Files\Git\bin\bash.exe` failed inside the Windows sandbox with `msys-2.0.dll` `NtCreateDirectoryObject 0xC0000022` (`LL-001`). The `gate`, `extract`, and `commit` shell blocks were reviewed by static line-by-line inspection (relying on the author's recorded dry-run only as supporting context, not independently re-executed in bash).
3. **No PyYAML parse by this reviewer**: `PyYAML` is not installed in `.venv` (and was intentionally not installed to avoid altering the environment); YAML validity was verified by static inspection and T1's regex contract test.
4. **Scheduled `snapshot_healthcheck.yml` runs on GitHub Actions**: Not inspected (`gh` CLI is not installed; browser inspection was not in scope).
5. **Core oversampling hypothesis**: Whether GitHub Actions actually delivers ≥80% of 30 trains captures/day when 59 slots are scheduled (rather than throttling per repository regardless of cron density) cannot be inferred from historical 30-slot manifests; only post-merge measurement (`HANDOVER.md` §6 E1) can test it.
6. **Monte Carlo jitter distribution**: The 500-day simulation used uniform `[0, 12]` and `[0, 30]` min latency with i.i.d. drops as a proxy; real GitHub cron delays can be correlated across consecutive slots during load spikes.

---

## 8. How to review this review
Re-run the commands in §6 against `main` @ `f1f39f8`, `origin/feat/t1-trains-cadence-gate` @ `25fa3dd`, and `origin/data-snapshots` @ `324e8e5`. Every finding in §5 cites exact file paths and line numbers on `origin/feat/t1-trains-cadence-gate`.

---

## 9. How to continue
1. **Project lead decides** how to handle the 4 `Should fix` items:
   - *Option 1 (Recommended)*: Apply SF-1 (fail-open warning + healthcheck upper bound), SF-2 (`25 → 22` min, if agreed), SF-3 (`ADR-002` §2.6 AEST sync), SF-4 (`LL-011` wording), and N-1/N-3 polish as one small follow-up commit on `feat/t1-trains-cadence-gate`, then merge into `main` and execute E1.
   - *Option 2*: Merge `feat/t1-trains-cadence-gate` @ `25fa3dd` as-is (0 `Must fix`) so the 24 h delivery test (E1) starts immediately, and fold SF-1/SF-3/SF-4 into the post-merge E1/E3 cleanup.
2. **Next independent review**: R2 (`ADR-003` on `docs/t7-adr-003-engine-layout` @ `5b54244`) remains open in `docs/HANDOVER.md` §4.

---

## 10. Rollback
Docs-only changes on `main`: remove `docs/worklog/2026-12-21-T1-review-gemini-4-neon.md` and `git checkout -- docs/HANDOVER.md AGENTS.md` (before commit) or `git revert <commit>` (after commit).
