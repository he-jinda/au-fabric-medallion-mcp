# Work Record — T1: Restore an Effective 30-Minute Sydney Trains Cadence (Option A)

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: `docs/proposals/2026-12-21-handoff-to-code.md` task T1. The project lead chose **Option A** (oversample cron + gate trains on stored state). The handoff file itself is committed on the T1 branch.
- **Branch / base / commit**: `feat/t1-trains-cadence-gate` from `main` @ `d06af87`; commit `25fa3dd` (this record). A later commit `e24db44` applies the review findings — see `2026-12-21-T1-review-fixes.md`.
- **Status**: Pushed to `origin`. **Not merged.** Reviewed by Gemini 4 Neon (`2026-12-21-T1-review-gemini-4-neon.md`: 0 Must fix, 4 Should fix). **This record describes `25fa3dd`; where it says 25 minutes, the branch now uses 20**, and the silent fail-open it describes now raises warnings. The workflow has never run on GitHub Actions in this form (scheduled runs use the file on `main`).

## 1. Goal and scope
Restore a ~30-minute capture cadence for Sydney Trains GTFS-R without a new secret or third-party scheduler, without changing any extractor during the 60-day capture window, and without growing Git storage through surplus runs.

In scope: `.github/workflows/scheduled_ingest.yml`, `.github/workflows/snapshot_healthcheck.yml` (comments and one warning string only), tests, and the documents listed in the handoff. Out of scope: any change to `src/ingestion/*.py` (none was needed — `cadence.py` is already table-agnostic).

## 2. Starting state and evidence
The 30-slot schedule from Phase 1.6 was not being delivered. Measured from the run manifests on `data-snapshots` @ `2a73702` (90 manifests, all `SUCCESS`: trains 44, hazards 41, static stops 3, Open-Meteo 2):

| Sydney day | Trains captures | Note |
| :-- | --: | :-- |
| Sat 19 Dec | 20 | mixed: the 11x/day schedule until Phase 1.6 landed, then 30 slots |
| Sun 20 Dec (full day) | **20 of 30 (67%)** | 06:59 07:37 08:34 09:04 09:37 10:08 10:58 11:58 12:49 13:44 14:45 15:44 16:40 17:55 18:53 19:43 20:36 21:34 22:32 23:46 |
| Mon 21 Dec (to 09:50) | 4 | 07:02 07:57 08:50 09:48 |

- Intra-day gaps between consecutive trains captures (gaps under 4 h, n = 40): median **56 min**, min 27, max 75; only 4 gaps ≤ 35 min.
- AM peak (07:00–09:30 Sydney): 3 snapshots on each of the three mornings; 5 slots were scheduled.
- Hazards: 17 captures on Sunday (3 of the 20 runs skipped hazards through the 45-minute gate).
- Sizes: trains Parquet 66.7–70.1 KB + `.pb.gz` 43.4–45.8 KB ≈ 113.5 KB per run on Monday AM vs ≈ 100–101.5 KB at the weekend → weekday factor ≈ **1.13×**. Branch total 10.14 MB / 272 files.

These numbers confirm section 0 of the handoff, with one correction: the handoff rounded the weekday factor to 1.15×.

Reproduce:

```bash
git fetch origin data-snapshots
mkdir -p /tmp/snap && git archive 2a73702 bronze/_manifests | tar -x -C /tmp/snap
python - /tmp/snap/bronze/_manifests <<'EOF'
import json, sys
from collections import defaultdict
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo
syd, days, ts = ZoneInfo("Australia/Sydney"), defaultdict(list), []
for f in sorted(Path(sys.argv[1]).rglob("raw_tfnsw_train_trip_updates_*.json")):
    d = json.loads(f.read_text(encoding="utf-8"))
    if d["status"] in {"SUCCESS", "EMPTY"}:
        t = datetime.fromisoformat(d["ingestion_ts_utc"]); ts.append(t)
        days[t.astimezone(syd).strftime("%a %d %b")].append(t.astimezone(syd).strftime("%H:%M"))
for day, times in days.items(): print(day, len(times), " ".join(times))
gaps = sorted(g for g in ((b - a).total_seconds() / 60 for a, b in zip(sorted(ts), sorted(ts)[1:])) if g < 240)
print("gaps n", len(gaps), "median", round(gaps[len(gaps) // 2]), "min", round(gaps[0]), "max", round(gaps[-1]))
EOF
git ls-tree -r -l 2a73702 | awk '{s+=$4; n++} END {print s/1048576 " MB", n " files"}'
```

On Windows Git Bash, replace `/tmp/snap` with a real directory outside the repository. Output when this was re-run on 2026-12-21 while writing this record:

```text
Sat 19 Dec 20 03:23 07:37 08:13 09:07 09:34 10:18 11:04 12:04 12:56 13:47 14:44 15:44 16:41 17:53 18:50 19:39 20:37 21:33 22:33 23:44
Sun 20 Dec 20 06:59 07:37 08:34 09:04 09:37 10:08 10:58 11:58 12:49 13:44 14:45 15:44 16:40 17:55 18:53 19:43 20:36 21:34 22:32 23:46
Mon 21 Dec 4 07:02 07:57 08:50 09:48
gaps n 40 median 56 min 27 max 75
10.141 MB 272 files
```

## 3. Steps performed
1. Read the handoff and its working rules; exported the manifests from `origin/data-snapshots` to a scratch directory (never checked out onto `main`) and recomputed the delivery figures above.
2. Created `feat/t1-trains-cadence-gate` from `main`. Deleted the 0-byte leftover `.git/stale-maintenance-lock-2` (handoff working rule 6).
3. Rewrote `scheduled_ingest.yml`: 59 cron slots; job-level `RECONCILE_CRON`; step order *checkout code → checkout `data-snapshots` → gate → (gated) validate secret → setup Python → pip install → extract → commit → fail-on-error*; trains and hazards each read their `run_*` output from the gate; `run_static_gtfs` dispatch default `false`.
4. Added 5 tests to `tests/test_pipeline.py` (section 7 of that file).
5. Replaced an invented timestamp in one new test with real manifest timestamps from 2026-12-18 UTC, including the shortest delivered gap (22:07:27 → 22:34:06, 26.6 min).
6. Extracted the gate step's shell script from the YAML and ran it locally in 8 scenarios (section 6).
7. Parsed both workflow files with PyYAML (installed to a scratch directory, not into the project venv) and listed every step's `if:` condition.
8. Updated the healthcheck comments, `ADR-002` §2.3 / §2.4 / §3, `PLAN.md` §2 / §3, `AGENTS.md` §3 / §6, appended `DEVLOG.md` "Phase 1.7" and `LESSONS_LEARNED.md` `LL-011`.
9. Appended a Phase 1.7 section to the git-ignored `docs/LEARNING_GUIDE.md` (local only; not in any commit).
10. Showed the diff to the lead, then committed (including the handoff proposal file, which the changed docs reference) and pushed.

## 4. Files changed
| File | Change | Why |
| :-- | :-- | :-- |
| `.github/workflows/scheduled_ingest.yml` | 5 cron entries → 59 slots/day; new `gate` step; all later steps gated; `RECONCILE_CRON` variable; `run_static_gtfs` default `false` | Core of Option A |
| `.github/workflows/snapshot_healthcheck.yml` | Comments and one warning string | Targets are capture targets, not cron slots; values unchanged (30 / 17 / 70%) |
| `tests/test_pipeline.py` | +5 tests, `re` and `timedelta` imports | Lessons become tests |
| `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` | §2.3 measured delivery table and the gate design (marked `Proposed`), §2.4 wording, §3 measured sizes and projection | Decision record |
| `docs/PLAN.md` | §2 capture strategy, §3 tree comments | Blueprint sync |
| `AGENTS.md` | §3 "In Review" entry for Phase 1.7, Phase 1.6 follow-up wording, §6 trains gate command | Status sync |
| `docs/DEVLOG.md` | "Phase 1.7" entry | STAR log |
| `docs/LESSONS_LEARNED.md` | `LL-011` with a guardrail proposal (pending approval) | Learning loop |
| `docs/proposals/2026-12-21-handoff-to-code.md` | Added (was untracked) | Referenced by the docs above |

## 5. Decisions and rationale
- **Cron strings exactly as the handoff specified** (`37,52 19` / `7,22,37,52 20-23` / `7,22,37,52 0-7` / `7,37 8-11` / `7 12`), 59 slots. The last string is byte-identical to before because Open-Meteo and the Sunday static GTFS run are keyed on it.
- **Gate interval 25 minutes, flat.** It sits between one slot width (15) and two (30): on-time delivery gives exactly 30-minute captures, and a dropped or late slot is recovered by the next slot. Consequence: evening slots are every 30 minutes, so evening trains can be captured every 30 minutes instead of hourly (up to ~34 captures/day). A time-of-day interval was rejected to keep one rule.
- **Run/skip wiring stays in the workflow shell**, not in a new Python module. Rejected alternative: a `capture_plan.py` module with unit tests. Reason: smallest possible change to a workflow that is live mid-capture; the shell is covered by the dry-run and a contract test.
- **Fail-open at three levels**: the CLI call is `$(python3 -m src.ingestion.cadence … || echo true)`; the gate step has `continue-on-error: true` and every later `if:` is `!= 'false'`; inside the extract step `${RUN_TRAINS:-true}`.
- **Reconciliation slot and manual dispatch always capture trains**; hazards stays gated on the reconciliation slot (as before) and always runs on dispatch (as before).
- **Secret validation moved behind the gate**: a run that does nothing does not need the secret.
- **`EXPECTED_TRAINS_PER_DAY` left at 30**: it is the floor being restored; completeness can exceed 100%.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` on the branch → **25 passed** (20 existing + 5 new): `test_cadence_trains_gate_turns_15_minute_slots_into_30_minute_captures`, `…_self_heals_within_one_slot_after_dropped_or_late_run`, `…_never_skips_runs_at_the_measured_delivered_cadence`, `test_cadence_gates_trains_and_hazards_independently`, `test_scheduled_ingest_cron_oversamples_and_matches_reconcile_slot`.
- Gate step dry-run (the `run:` block of step `id: gate`, executed with bash; env `RECONCILE_CRON="7 12 * * *"`, `TRAINS_MIN_INTERVAL_MINUTES=25`, `HAZARDS_MIN_INTERVAL_MINUTES=45`; manifests fabricated N minutes old):

  | # | Event / cron | Trains age / hazards age | `run_trains` | `run_hazards` | `any_due` |
  | --: | :-- | :-- | :-- | :-- | :-- |
  | 1 | schedule, `7,22,37,52 20-23 * * *` | 10 / 10 min | false | false | false |
  | 2 | schedule, `7,22,37,52 0-7 * * *` | 30 / 30 | true | false | true |
  | 3 | schedule, `7,37 8-11 * * *` | 15 / 60 | false | true | true |
  | 4 | schedule, `7 12 * * *` | 5 / 5 | true | false | true |
  | 5 | `workflow_dispatch` | 5 / 5 | true | true | true |
  | 6 | schedule, snapshot store missing | — | true | true | true |
  | 7 | schedule, `python3` exits 1 | — | true | true | true |
  | 8 | schedule, `python3` not on `PATH` | — | true | true | true |

- Gate CLI against the real manifests export: `false` 12.5 minutes after the latest trains capture.
- Both workflow files parse as YAML; steps 4–8 carry `if: steps.gate.outputs.any_due != 'false'`, step 9 additionally `&& steps.extract.outputs.any_failed != '0'`; `bash -n` passes on the gate and extract scripts.

## 7. Not verified / known limits
- **Not run on GitHub Actions.** Expression evaluation, the runner's system `python3`, and step skipping are untested in the real environment.
- **The core hypothesis is unproven**: it is not known that GitHub delivers more runs when more slots are scheduled.
- The gate runs roughly 40 seconds before the extractor stamps its manifest, so the effective threshold is about 25.7 minutes of manifest-to-manifest gap; the shortest real gap seen was 26.6 minutes — a thin margin.
- The `concurrency` group keeps only one pending run; with 59 slots, bunched delayed runs may replace each other. Not measured.
- A skipped run still checks out all of `data-snapshots` at depth 1 (≈10 MB now, ≈300 MB by the end of the window). Not optimised.
- The two scheduled `snapshot_healthcheck.yml` runs were not inspected (`gh` is not installed on the authoring machine).

## 8. How to review
```bash
git fetch origin
git diff --stat main...origin/feat/t1-trains-cadence-gate
git checkout feat/t1-trains-cadence-gate && pytest tests/test_pipeline.py -q   # expect 25 passed
git diff main...origin/feat/t1-trains-cadence-gate -- .github/workflows/scheduled_ingest.yml
```
Questions to try to break:
1. Can any path make a run silently capture nothing when it should capture (fail-closed)? Trace `gate` failure, empty outputs, and the final failure step when `extract` is skipped.
2. Is `RECONCILE_CRON` byte-identical to the last `schedule` entry, and does `github.event.schedule` equal that string for scheduled runs?
3. Is 25 minutes right given the ~40 s offset and the 26.6-minute real gap? Would 24 or 20 be safer, and what would that cost in extra captures?
4. Is up-to-30-minute evening capture acceptable, or should evenings stay hourly?
5. Does the `concurrency` setting interact badly with 59 slots?
6. Re-run the delivery measurement (section 2) on the current `data-snapshots` — do the figures still hold?
7. Do the `ADR-002` amendments match the code, and are all numbers traceable to section 2?

## 9. How to continue
1. After review and the lead's approval, merge into `main` (the change only takes effect then).
2. Confirm the next 3–4 scheduled runs on GitHub Actions and the resulting commits on `data-snapshots`; confirm that at least one run exits green with "Nothing due".
3. Measure trains completeness for 24 h. **Decision rule**: below ~80% of 30 captures/day → implement Option B from the handoff (external scheduler calling `workflow_dispatch`); if neither restores the cadence → Option C (accept hourly and re-justify `prediction_lead_minutes <= 15` in `ADR-002` §2.3).
4. Update the capture table in `README.md` (T2 branch) with re-measured figures.
5. Lead decision still open: the `LL-011` guardrail (merge it with the applied `LL-010` rule if approved).
6. Move `ADR-002`'s 2026-12-21 amendment from `Proposed` to accepted wording once the review and the measurement are done.

## 10. Rollback
`git revert 25fa3dd` on `main` restores the 30-slot schedule and ungated trains. No data migration is involved; manifests and snapshots written under either version are compatible.
