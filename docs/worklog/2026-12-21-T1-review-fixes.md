# Work Record — T1: Fixes After Cross-Model Review R1

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: Review R1 by Gemini 4 Neon (`2026-12-21-T1-review-gemini-4-neon.md`): 0 Must fix, 4 Should fix (SF-1..SF-4), 5 Note (N-1..N-5). The project lead asked the author to assess the findings and then to apply the fixes on the branch before merge, with the trains gate interval set to **20 minutes**.
- **Branch / base / commit**: `feat/t1-trains-cadence-gate`; fix commit `e24db44` on top of `25fa3dd` (7 files, +200 / −38)
- **Status**: Pushed. **Not merged.** The fixes change the workflow that was reviewed, so they have not been seen by a second model yet: a re-check of `25fa3dd..e24db44` is requested (`docs/HANDOVER.md` §4, R1b). Never run on GitHub Actions.

## 1. Goal and scope
Apply the review findings that should be fixed before merge, so that the 24-hour delivery measurement after merge runs against the final configuration (every later workflow change would restart it). In scope: both workflows, tests, `ADR-002`, `LESSONS_LEARNED`, `DEVLOG`, `AGENTS.md` §3 / §6 on the T1 branch. Out of scope: `src/` (unchanged), N-2 and N-5 (recorded only — see section 5).

## 2. Starting state and evidence
The author's assessment of the review, checked against the branch before changing anything:

| Finding | Assessment | Evidence gathered by the author |
| :-- | :-- | :-- |
| SF-1 silent fail-open | Valid, **and the proposed fix was incomplete** | `src/ingestion/cadence.py` fails open *internally*: on an unreadable store it returns `true` with exit code 0 and puts the reason on stderr only. Warning on `steps.gate.outcome != 'success'` (the reviewer's fix) would not see that path. |
| SF-2 25-minute margin | Valid | Re-ran an independent simulation (below): reproduces the reviewer's numbers; 20 does slightly better than the reviewer's 22 with no gap under 20 minutes. |
| SF-3 `ADR-002` §2.6 stale | Valid — author's omission | The reviewer's AEST times were re-derived from the cron strings and are correct. |
| SF-4 `LL-011` wording | Valid (Note-level) | — |
| N-1, N-3, N-4 | Valid, cheap | N-1 is at lines 116 and 130 of `snapshot_healthcheck.yml` (the review says 115 / 129). |
| N-2 single reconciliation slot | Valid, but pre-dates T1 (Phase 1.6 design) | Not changed. |
| N-5 | Agreed | No change on T1; `AGENTS.md` §3 clean-up is execution item E3. |

Simulation (50 daytime 15-minute slots, gate-to-manifest offset 0.75 min, 2,000 days per scenario, uniform independent delays, fixed seed):

| Scenario | Interval | Captures / daytime | Gaps > 35 min | Gaps < 20 min |
| :-- | --: | --: | --: | --: |
| On time (0–2 min late) | 25 / 22 / 20 | 25.0 | 0 | 0 |
| 20% dropped, 0–12 min late | 25 | 20.4 | 9.3 | 0 |
| | 22 | 22.0 | 7.4 | 0 |
| | 20 | 23.3 | 6.4 | 0 |
| | 18 | 24.6 | 5.5 | 1.4 |
| 33% dropped, 0–30 min late | 25 | 17.7 | 10.5 | 0 |
| | 22 | 19.0 | 9.6 | 0 |
| | 20 | 19.8 | 9.2 | 0 |
| 50% dropped, 0–45 min late | 25 | 14.8 | 10.2 | 0 |
| | 20 | 16.2 | 9.5 | 0 |

Margin at the shortest real delivered gap (26.64 min manifest-to-manifest), for gate-to-manifest offsets of 0.67 / 1.0 / 1.5 min: at 25 → 0.97 / 0.64 / 0.14 min; at 22 → 3.97 / 3.64 / 3.14; at 20 → 5.97 / 5.64 / 5.14.

## 3. Steps performed
1. Read the review record; checked every cited location on `origin/feat/t1-trains-cadence-gate` (`git show <branch>:<file>`; on Git Bash this needs `MSYS_NO_PATHCONV=1`).
2. Read `src/ingestion/cadence.py` to see how the CLI reports errors (finding about SF-1 above).
3. Wrote and ran the simulation; computed the margins.
4. Reported the assessment to the lead; the lead chose 20 minutes and asked for the fixes.
5. Committed the reviewer's record and handover update to `main` on the reviewer's behalf (`f9580fd`), with the lead's approval, so the branch could be checked out cleanly.
6. On `feat/t1-trains-cadence-gate`: edited the two workflows, the tests, then the documents (scripts that keep each file's newline style).
7. Ran the test suite; the new doc-consistency assertion failed until `ADR-002` was updated (as intended), then 27 passed.
8. Extracted the gate step's shell from the YAML and ran it in 10 scenarios (section 6). The first harness run was wrong — every scenario reported a gate error because the `python3` shim was not found (`PATH` entries must be POSIX paths under Git Bash, and `env -i` must keep `SYSTEMROOT` for the Windows Python). Fixed the harness and re-ran.
9. Parsed both workflows with PyYAML (installed into a scratch directory only) and compiled the health check's inline Python.
10. Showed the diff to the lead; committed and pushed after approval.

## 4. Files changed (commit `e24db44`)
| File | Change |
| :-- | :-- |
| `.github/workflows/scheduled_ingest.yml` | `TRAINS_MIN_INTERVAL_MINUTES` 25 → 20; gate script: `gate_due()` helper, reasons collected in `${RUNNER_TEMP}/cadence_gate.log`, `::warning::Cadence gate failed open (...)` on CLI error or on the phrases `fail-open` / `no completed capture`; the silent `\|\| echo true` removed; new step "Warn if the cadence gate step itself failed" (`if: steps.gate.outcome == 'failure'`); header comments |
| `.github/workflows/snapshot_healthcheck.yml` | `MAX_COMPLETENESS_PCT: "150"` and an `elif pct > max_pct` warning; wording "capture targets" (N-1) |
| `tests/test_pipeline.py` | Constant 20; self-heal scenario rewritten for 20; new `test_cadence_trains_gate_late_slot_captures_instead_of_leaving_a_long_gap`; real-timestamp replay uses a 3-minute margin; contract assertions on the six gated `if:` conditions (N-3) and on `ADR-002` stating the same interval; new `test_workflows_alert_when_the_cadence_gate_fails_open` |
| `docs/ADR/ADR-002-static-gtfs-and-corridor-mapping.md` | §2.3: `>= 20`, why 20 and not 25 (with the simulation and its limits), fail-open alarms; §2.4 health-check bounds; §2.6 rewritten for the 59-slot schedule in AEST (SF-3); §3 units (N-4), worst-case storage (~445 MB / 60 days), commit counts |
| `docs/LESSONS_LEARNED.md` | `LL-011` wording (SF-4); new `LL-012` (fail-open needs an alarm), `LL-013` (thresholds from error costs and a sensitivity check), `LL-014` (update every section that restates a changed decision), each naming the reviewer as the finder |
| `docs/DEVLOG.md` | Phase 1.7 status and wording; new "Review R1 Fixes" subsection |
| `AGENTS.md` | §3 Phase 1.7 entry (20 min, 27 tests, review status), §6 command |

## 5. Decisions and rationale
- **20 minutes** (lead's decision on the author's recommendation; the reviewer proposed 22). Too high costs a longer gap in the data; too low costs one extra ~113 KB capture. 20 keeps on-time behaviour identical (15-minute slots still collapse to 30-minute captures) and its minimum gap is 20.75 minutes. 18 was rejected: it starts producing gaps under 20 minutes.
- **SF-1 in three layers** rather than the reviewer's two, because of the internal fail-open path: (a) warn from the gate script on CLI error or on the gate's own fail-open reason; (b) warn when the step failed; (c) an upper bound in the daily health check as the catch-all.
- **`cadence.py` left untouched.** The warning is raised by the shell, which greps the gate's stderr for the two phrases `cadence.py` emits; a test pins those phrases in the source so a rewording cannot silently disable the warning.
- **Upper bound 150%, not the reviewer's 135%.** With a 20-minute gate, legitimate maxima are about 45/30 = 150% (trains) and 22/17 ≈ 130% (hazards); a stuck-open gate gives 197% and 347%. 135% could raise false alarms on a day with many late slots.
- **N-2 not changed.** Open-Meteo and the Sunday static GTFS still depend on the single `7 12 * * *` slot. Making them state-driven would be a second behavioural change to a live workflow inside a task about trains; a missed Sunday can be repaired with a manual dispatch (`run_static_gtfs=true`). It is listed in `docs/HANDOVER.md` §8 and in the E1 checks.
- **Fix before merge, not after**, so the 24-hour measurement is taken once, on the final configuration.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` on the branch → **27 passed** (25 before; 2 new).
- Real shortest gap (22:07:27 → 22:34:06 UTC on 2026-12-18) through `is_capture_due` with offsets 1 / 1.5 / 3 min: at 25 → due, due, **not due**; at 22 and at 20 → due in all three.
- Gate script dry-run (extracted `run:` block, `bash`, `TRAINS_MIN_INTERVAL_MINUTES=20`, `HAZARDS_MIN_INTERVAL_MINUTES=45`; manifests fabricated N minutes old):

  | # | Scenario | `run_trains` | `run_hazards` | `any_due` | Warning |
  | --: | :-- | :-- | :-- | :-- | :-- |
  | 1 | schedule; trains 10 min, hazards 10 min | false | false | false | none ("Nothing due" notice) |
  | 2 | schedule; both 22 min | true | false | true | none |
  | 3 | schedule; trains 17 min, hazards 60 min | false | true | true | none |
  | 4 | reconciliation slot; both 5 min | true | false | true | none |
  | 5 | `workflow_dispatch`; both 5 min | true | true | true | none |
  | 6 | snapshot store missing | true | true | true | `manifests-missing-or-unreadable` |
  | 7 | `python3` exits 1 | true | true | true | `trains-gate-error hazards-gate-error` |
  | 8 | `python3` not on `PATH` | true | true | true | `trains-gate-error hazards-gate-error` |
  | 9 | manifest directory present, no completed capture | true | true | true | `manifests-missing-or-unreadable` |
  | 10 | `RUNNER_TEMP` not writable | true | true | true | `trains-gate-error hazards-gate-error` |

  Exit code 0 in all ten. `bash -n` passes on the gate and extract scripts.
- PyYAML: both workflows parse; `scheduled_ingest.yml` has 10 steps — gate (`continue-on-error: true`), the new warning step (`if: steps.gate.outcome == 'failure'`), five steps with `if: steps.gate.outputs.any_due != 'false'`, and the final step with `... && steps.extract.outputs.any_failed != '0'`; gate env `20` / `45`; health-check env `30` / `17` / `70` / `150`.
- The health check's inline Python compiles.
- `git merge-tree --write-tree` of the fixed branch with `main` and with T7 → clean.
- `git diff --name-only 25fa3dd e24db44` contains no path under `src/`.

## 7. Not verified / known limits
- **Not run on GitHub Actions**, like the rest of T1. In particular `steps.gate.outcome == 'failure'` under `continue-on-error` is written from GitHub's documentation, not observed.
- **The health check's new `elif pct > max_pct` branch was compiled, not executed.**
- **The fixes have not been reviewed by a second model.**
- The simulation assumes uniform, independent delays; real GitHub delays are bursty and correlated. It supports the direction of the change, not a forecast of completeness.
- Whether GitHub delivers more runs with 59 slots is still the unproven hypothesis; only the post-merge measurement (E1) answers it.
- With the 20-minute gate the `prediction_lead_minutes <= 15` default in `ADR-002` §2.3 is still only as good as the delivered cadence.
- The warning relies on two phrases in `cadence.py`'s stderr; the test pins them, but it is string matching.

## 8. How to review (R1b — a re-check of the fix commit only)
```bash
git fetch origin
git diff 25fa3dd e24db44 --stat
git diff 25fa3dd e24db44 -- .github/workflows/ tests/
```
1. Does every finding in the review record have a matching change, and is anything changed that no finding asked for?
2. Can the new gate script fail *closed* anywhere (`gate_due`, the `if ! VAR="$(...)"` form, the log redirect when `RUNNER_TEMP` is unusable)?
3. Is 20 acceptable to the reviewer who proposed 22? Is 150% a sound upper bound?
4. Can the new warning step or the `grep` produce a warning on a healthy run (false alarm on all 59 slots would be noise)?
5. Do `ADR-002` §2.3 / §2.6 / §3 now agree with the workflow?

## 9. How to continue
1. R1b re-check by a model other than Claude Fable 5.2, then the lead merges `feat/t1-trains-cadence-gate` (`docs/HANDOVER.md` §5).
2. E1 the same day: first 3–4 scheduled runs, one "Nothing due" run, no unexpected `::warning::Cadence gate` annotation, then 24 hours of completeness; also confirm that Open-Meteo (daily) and static GTFS (Sunday) still land (N-2).
3. Lead decisions: guardrail proposals in `LL-011`, `LL-012`, `LL-013`.

## 10. Rollback
`git revert e24db44` on the branch (or, after merge, on `main`) returns to the reviewed `25fa3dd` behaviour: 25-minute interval, silent fail-open, no upper bound.
