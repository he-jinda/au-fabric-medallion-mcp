# Live Handover — Current State and Instructions for the Next Agent

> **Every AI agent reads this file in full at the start of every session** (`AGENTS.md` §2), then follows §1. It is overwritten in place whenever a part of work ends (`AGENTS.md` §5.7), so it always describes *now*. The step-by-step history behind each line is in [`docs/worklog/`](worklog/README.md).

- **Last updated**: 2026-12-21 11:55 AEDT (2026-12-21 00:55 UTC)
- **Updated by**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Project lead**: the repository owner. The lead approves every push, merge and decision. Agents propose; the lead decides.
- **Where this file lives**: on `main`, and it is maintained there (`AGENTS.md` §5.7). Task branches cut before `6646d4c` do not contain it — read it from `origin/main`.

---

## 1. What to do when you start (follow in order)

**Step 1 — Sync and compare.** Run this and compare the output with the table in §3. Git is the truth: if they differ, someone worked after this file was written — say so to the lead, then correct this file as part of your work.

```bash
git fetch origin --prune
git status --short && git branch --show-current
git for-each-ref --format='%(refname:short) %(objectname:short)' refs/remotes/origin
git log --oneline -1 origin/main
git log --format='%h %ci %s' -3 origin/data-snapshots
```

**Step 2 — Read the rules in §2.** They apply to every task below.

**Step 3 — Decide your role.**

| Situation | What you do |
| :-- | :-- |
| The lead gave you a specific instruction | Do that. Use §4–§8 as context. |
| No specific instruction, and you are a **different AI model** from the author of an item in §4 (Review queue) | Review the first such item, following its instructions. Report findings; do not change the author's branch. |
| No specific instruction, and you are the same model as the author (or §4 is empty) | Take the first item in §6 (Execution queue) whose preconditions are all met. |
| Nothing is unblocked | Do not invent work. Tell the lead what is blocked and on what (§7). |

State your exact model ID in your first message and in every record you write — the review gate depends on it.

**Step 4 — When your part of the work ends** (before you report it as done): write a work record in `docs/worklog/` and overwrite this file, as `AGENTS.md` §5.7 requires.

---

## 2. Standing rules (in force until the lead changes them)

From the lead's handoff of 2026-12-21 (`docs/proposals/2026-12-21-handoff-to-code.md`, currently only on branch `feat/t1-trains-cadence-gate`) and the lead's instructions during that session:

1. **One branch per task**, created from `main`. Run `pytest tests/test_pipeline.py` before every commit.
2. **Show the diff and wait for the lead's explicit approval before every commit and push.** Never open a pull request, merge, or mark an ADR `Accepted` unless the lead asks.
3. **Only T1 may touch `.github/workflows/scheduled_ingest.yml`, `.github/workflows/snapshot_healthcheck.yml` or `src/ingestion/`.** The capture window is live; every other task is docs / config only. T5 may add one new workflow file and must not edit the two existing ones.
4. **`data-snapshots` receives an automated push about once an hour.** Work on it only in a temporary worktree, always `git pull --rebase` first, never touch `bronze/`, never force-push. Never check data files out onto `main` or a task branch.
5. **Cross-model review before merge** for T1, T8 and every ADR (`AGENTS.md` §5.6): the reviewer must be a different AI model from the author.
6. **Verify external facts from the official pages** (licence terms, runtime and package versions), not from memory, and record the source and date.
7. **Record everything** (`AGENTS.md` §5.7): a work record per part, and this file kept current. Say plainly what was *not* verified.
8. The guardrails in `AGENTS.md` §4 (read-only MCP, secret hygiene, zero silent drops, idempotent `MERGE`, UTC keys, branch hygiene, v1 scope freeze) always apply.

**Decisions the lead has made (2026-12-21)**

| Topic | Decision |
| :-- | :-- |
| T1 cadence fix | Option A — oversampled cron + manifest-driven trains gate |
| T2 code licence | MIT |
| T6 guardrails `LL-009`, `LL-010` | Both approved and applied |
| T7 transformation engine | PySpark + `delta-spark` |
| Records and handover | A complete step-by-step technical record after every part of work, and detailed handover instructions in the mandatory-reading documents, so any AI can pick up, review or continue |

---

## 3. Repository state (as of "Last updated")

`main` = `origin/main` contains Phase 1.6 + T2 + T3 + T6 + the handover protocol. On 2026-12-21 it was fast-forwarded from `d06af87` to `6646d4c` (T3), then T2 and T6 were merged with merge commits `e6f243d` and `a52fb99` (all docs only). Commits on `main` after `6646d4c` that touch only `docs/HANDOVER.md`, `docs/worklog/` and `AGENTS.md` §7 are handover updates like this one — a record cannot name the hash of the commit that contains it, so check `git log --oneline --first-parent a52fb99..origin/main`. **T1 and T7 step 1 are not merged, and no pull request is open.** The production schedule is therefore still the Phase 1.6 workflow on `main`.

| Task | Branch | Tip | Changes | Gate before merge | Record |
| :-- | :-- | :-- | :-- | :-- | :-- |
| T1 — trains cadence gate | `feat/t1-trains-cadence-gate` | `e24db44` (= `25fa3dd` + review fixes) | `25fa3dd`: 9 files, +461 / −68; `e24db44`: 7 files, +200 / −38 (both workflows, tests, ADR-002, docs) | Review R1 done on `25fa3dd`; **re-check R1b of the fix commit** | [T1](worklog/2026-12-21-T1-trains-cadence-gate.md), [review](worklog/2026-12-21-T1-review-gemini-4-neon.md), [fixes](worklog/2026-12-21-T1-review-fixes.md) |
| T2 — licence, README | `docs/t2-license-readme` | `263cda2` | 3 files, +181 | **Merged into `main`** at `e6f243d` (2026-12-21) | [T2](worklog/2026-12-21-T2-license-readme-attribution.md), [merge](worklog/2026-12-21-merge-T2-T6-into-main.md) |
| T3 — entry files, handoff, handover protocol | `docs/t3-entry-files-session-handoff` | `6646d4c` | 11 files, +834 / −5 | **Merged into `main`** (2026-12-21) | [T3](worklog/2026-12-21-T3-entry-files-session-handoff.md), [protocol](worklog/2026-12-21-handover-protocol.md), [merge](worklog/2026-12-21-merge-T3-handover-into-main.md) |
| T6 — apply `LL-009` / `LL-010` | `docs/t6-apply-ll009-ll010-guardrails` | `78d887c` | 2 files, +14 / −3 | **Merged into `main`** at `a52fb99` (2026-12-21) | [T6](worklog/2026-12-21-T6-apply-ll009-ll010-guardrails.md), [merge](worklog/2026-12-21-merge-T2-T6-into-main.md) |
| T7 step 1 — `ADR-003` | `docs/t7-adr-003-engine-layout` | `5b54244` | 4 files, +191 / −7 | Smoke test + cross-model review | [T7 step 1](worklog/2026-12-21-T7-step1-adr-003-engine-layout.md) |
| T2 — snapshot README | `data-snapshots` | `aba5351` (README only) | live | — | [T2](worklog/2026-12-21-T2-license-readme-attribution.md) |

- `data-snapshots` tip when this was written: `324e8e5` (automated capture 2026-12-20T23:43:45Z, 6 files), directly on top of `aba5351`. **No newer capture had landed by 00:54 UTC (70 minutes)**; the longest gap seen so far is 75 minutes, so this is at the edge of normal — the next agent should confirm that captures have resumed (§8).
- Tests: `pytest tests/test_pipeline.py` → 20 passed on `main`; **27 passed** on the T1 branch @ `e24db44`; 20 passed on the T7 branch.
- Merge simulation (`git merge-tree --write-tree`): T1 @ `e24db44` and T7 each merge cleanly into `main` @ `f9580fd`.
- T1 and T7 were cut from `d06af87`, so they do not contain `docs/HANDOVER.md`, `docs/worklog/`, `LICENSE` or `README.md`. That is expected; do not copy these files onto them.
- The remote branches `docs/t2-license-readme`, `docs/t3-entry-files-session-handoff` and `docs/t6-apply-ll009-ll010-guardrails` still exist; all three are fully contained in `main` and can be deleted — that is the lead's call.
- Local-only, not in git: `docs/LEARNING_GUIDE.md` (git-ignored; has a Phase 1.7 section, no Phase 1.6 section), `.env`.

---

## 4. Review queue (for a model other than the author)

Author of every open item: **Claude Fable 5.2**. A Claude Fable / Mythos 5.2 session does not satisfy the gate for them. Open now: **R1b** (small, blocks the T1 merge) and **R2**.

How to review, for every item:
- Read the linked work record first; its section 8 has the checklist and commands, and section 7 lists what the author did not verify — start there.
- Validate against real data on `origin/data-snapshots` where the item allows it (export with `git archive`; never check the branch out over your working tree).
- Write your findings as a review record `docs/worklog/YYYY-MM-DD-<task>-review-<your-model>.md`, each finding marked `Must fix` / `Should fix` / `Note` with file and line, evidence, and a suggested fix. Then update §4 and §7 of this file.
- Do not push to the author's branch. Fixes are made by whoever the lead assigns.
- Findings the author missed are logged in `docs/LESSONS_LEARNED.md` by the agent that fixes them (`AGENTS.md` §5.6).

**R1 — T1, `feat/t1-trains-cadence-gate` @ `25fa3dd`** → [record](worklog/2026-12-21-T1-trains-cadence-gate.md) | **Reviewed (2026-12-21) by Google Antigravity — Gemini 4 Neon (High)** → [review](worklog/2026-12-21-T1-review-gemini-4-neon.md)
Verdict: **0 Must fix, 4 Should fix, 5 Note** (safe to merge if lead accepts deferring minor fixes, or apply Should-fix polish on the branch first — see §7 D3/D4). No fail-closed path found; `pytest` 25/25 passed on exported branch; `python -S` confirmed stdlib-only `cadence.py`; `git merge-tree` clean against `main` @ `f1f39f8`; live `origin/data-snapshots` @ `324e8e5` confirmed ongoing ~55-min median delivery gap. Key `Should fix` items: (SF-1) silent fail-open storm has no warning in `scheduled_ingest.yml` and no upper-bound completeness alert in `snapshot_healthcheck.yml`; (SF-2) `25` min leaves ~8 s cold-cache margin on the 26.64-min shortest real gap — recommend `22` min; (SF-3) `ADR-002` §2.6 AEST evening text contradicts `7,37 8-11 * * *`; (SF-4) `LL-011` still calls `LL-010` "pending" after T6 merged. Note: local `bash` dry-run and PyYAML parse could not run in reviewer's Windows sandbox (documented in review §7).

**R1b — re-check of the T1 fix commit, `25fa3dd..e24db44`** → [fixes record](worklog/2026-12-21-T1-review-fixes.md) — **Open**
All four `Should fix` items and N-1, N-3, N-4 were applied by the author on the branch (the lead chose a 20-minute interval; the reviewer had proposed 22). The fixes change the reviewed workflow and have not been seen by a second model. Scope: only `git diff 25fa3dd e24db44`. Focus (section 8 of the fixes record): does each finding have a matching change and nothing else; can the new gate script fail closed (`gate_due`, the log redirect when `RUNNER_TEMP` is unusable); can the new warnings fire on a healthy run; are 20 minutes and the 150% health-check upper bound sound; do `ADR-002` §2.3 / §2.6 / §3 agree with the workflow. Report as a short review record; the original reviewer (Gemini 4 Neon) is the natural choice.

**R2 — `ADR-003`, `docs/t7-adr-003-engine-layout` @ `5b54244`** → [record](worklog/2026-12-21-T7-step1-adr-003-engine-layout.md) — **Open (awaiting cross-model review)**
Focus: re-check the version facts against the live pages; run the smoke test if you have Python 3.13 + Java 21 (it has never been run); challenge whether Spark is the right engine for tens of megabytes; check the `fabric/workspace/` layout against the current Fabric Git-format documentation.

---

## 5. Merge queue (the lead merges, or asks an agent to)

Recommended order — all pairs merge cleanly, so the order is about dependencies, not conflicts:

1. `feat/t1-trains-cadence-gate` @ `e24db44` — after the R1b re-check. **This changes production**: do the post-merge checks in §6 item E1 the same day.
2. `docs/t7-adr-003-engine-layout` — after the smoke test and review R2.

Done on 2026-12-21, at the lead's request: `docs/t3-entry-files-session-handoff` (fast-forward to `6646d4c`), `docs/t2-license-readme` (merge commit `e6f243d`), `docs/t6-apply-ll009-ll010-guardrails` (merge commit `a52fb99`).

After each merge, the agent that performs it updates this file and writes a short merge record (`AGENTS.md` §5.7).

There is no `gh` CLI on the lead's workstation; pull requests are opened on github.com.

---

## 6. Execution queue (take the first item whose preconditions are met)

**Right now every item is blocked**: E1–E5 wait for T1 to be merged (which waits for the R1b re-check in §4 and the lead's merge), and E6–E8 wait for the lead's choice of a Spark environment (§7 D1). The useful next action is a review (§4).

| # | Task | Preconditions | Done when |
| :-- | :-- | :-- | :-- |
| E1 | **Post-merge check of T1** | T1 merged into `main` | Next 3–4 scheduled runs are green; at least one run ends with the "Nothing due" notice and no commit; no run shows a `::warning::Cadence gate ...` annotation on a healthy day; the daily Open-Meteo capture and the Sunday static GTFS capture still land (they depend on the single `7 12 * * *` slot — review note N-2; repair a missed one with a manual dispatch); 24 h of trains captures measured with the script in the T1 record §2. If below ~80% of 30/day → propose Option B (external scheduler) to the lead. Results in a work record; `ADR-002` §2.3 amendment wording updated. |
| E2 | **Refresh the capture table in `README.md`** | E1 measured (T2 is merged) | Table shows the re-measured figures; the "fix in review" note is gone. |
| E3 | **Bring `AGENTS.md` §3 and `docs/DEVLOG.md` up to date** | T1 merged. Do not do this earlier: T1 rewrites the Phase 1.6 line in `AGENTS.md` §3, inserts the Phase 1.7 entry right after it and appends to the end of `docs/DEVLOG.md`, so editing those places on `main` first would create conflicts. (T2, T3, T6 are merged.) | §3 records T2 / T3 / T6 / T7 step 1 and ticks the Phase 1.6 follow-up "add `LICENSE` + data attribution + `README.md`"; `DEVLOG.md` has an entry for them. |
| E4 | **T4 — doc hygiene and skill restructure** (handoff T4) | T1 merged (it edits the same files; T3 and T6 are merged) | `AGENTS.md` §4 links to the skill instead of repeating it; `skills/fabric-adapter` renamed to `skills/project-sydney-fabric` with all paths updated; `core-data-qa` free of project-specific paths; `CLAUDE.md` / `GEMINI.md` listed in the `docs/PLAN.md` tree. Keep `docs/HANDOVER.md` in the mandatory reading when §2 is rewritten. |
| E5 | **T5 — CI and lint** (handoff T5) | E4 done (avoids reformat conflicts) | New `.github/workflows/ci_tests.yml` on push / PR to `main` only; `pyproject.toml` with ruff config; reformat in a separate commit; tests green. Note: the handoff says Python 3.12 — Spark tests will need a separate Python 3.13 + Java 21 job. |
| E6 | **`ADR-003` smoke test** | Lead has chosen a Spark environment (§7 D1) | `.devcontainer/` (Python 3.13, Java 21) exists; `pip install -r requirements-dev.txt` and the `ADR-003` §2.4 smoke test pass; output recorded in `ADR-003` §5. |
| E7 | **T7 step 3 — `src/quality/contracts.py` skeleton** | `ADR-003` accepted and merged | Rule IDs, bounds, merge keys, corridor centroids, `MAX_CORRIDOR_DISTANCE_KM`, T-line pattern, public entry-point signatures; no implementation. |
| E8 | **T7 step 4 — frozen acceptance tests, then open the A/B branches** | E7 done | Positive tests by one model, adversarial tests by the other; fixture < 500 KB from a pinned `data-snapshots` commit including hazards files from before and after 2026-12-19; `feat/impl-gemini` and `feat/impl-claude` opened from the same commit; model IDs recorded in `docs/BENCHMARK.md`. |
| E9 | **T8 — Phase 2–3 items** (handoff T8: C1–C4) | Phase 2 under way | See the handoff. Includes disabling both scheduled workflows around **2027-02-16**. |

Task definitions in full: `docs/proposals/2026-12-21-handoff-to-code.md` (`git show origin/feat/t1-trains-cadence-gate:docs/proposals/2026-12-21-handoff-to-code.md` until T1 is merged).

---

## 7. Waiting on the project lead

| # | Decision or action | Why it matters |
| :-- | :-- | :-- |
| D1 | Choose the local Spark environment: Docker Desktop (Dev Container), WSL2, or GitHub Codespaces | Blocks E6 → E7 → E8, i.e. all of Phase 2. The workstation has Java 11, no Docker, no WSL. |
| D2 | Approve or drop the guardrail proposals in `LL-011`, `LL-012` and `LL-013` (on the T1 branch) | `LL-011` and `LL-012` would extend the existing "State-Driven Scheduling (Fail-Open)" rule; `LL-013` would extend "Evidence-Based Rule Acceptance". None is applied until approved. |
| D3 | Arrange the R1b re-check of the T1 fix commit and the cross-model review R2 (`ADR-003`) | Decided on 2026-12-21: fix SF-1..SF-4 before merge, interval 20 minutes — done in `e24db44`. R1b blocks merging T1; R2 blocks accepting `ADR-003`. |
| D4 | Merge `feat/t1-trains-cadence-gate` (after R1b) and `docs/t7-adr-003-engine-layout` (after R2 + smoke test) | `main` contains T2, T3, T6 and the handover protocol; T1 has passed R1 and has its fixes applied; T7 step 1 awaits R2 + smoke test. |

---

## 8. Open issues and things nobody has verified

- T1's workflow has never run on GitHub Actions; that denser cron yields more delivered runs is a hypothesis. In the fix commit, `steps.gate.outcome == 'failure'` is written from GitHub's documentation, and the health check's new upper-bound branch was compiled but not executed.
- `data-snapshots`: no automated capture between 2026-12-20T23:43:45Z and 00:54 UTC on 2026-12-21 (70 min; previous maximum 75). If the next fetch still shows `324e8e5`, look at the `scheduled_ingest.yml` runs on GitHub Actions before doing anything else.
- Review note N-2 (not changed): Open-Meteo incremental and the Sunday static GTFS run depend on the single `7 12 * * *` cron slot, which has been delivered ~38–40 minutes late on both days so far. A dropped Sunday slot delays static GTFS by a week unless someone dispatches it manually.
- `ADR-003`: nothing executed — no install, no smoke test, no Dev Container.
- `GEMINI.md` import checked in Antigravity (2026-12-21): `AGENTS.md` is loaded directly into rules and `GEMINI.md` resolves `@./AGENTS.md` / `@./docs/HANDOVER.md` paths, though `docs/HANDOVER.md` is not auto-inlined and must still be read explicitly via `read_file` (as `AGENTS.md` §2 directs). Gemini CLI not tested yet.
- TfNSW Acceptable Use Policy and Privacy Policy not read (licence page and Terms were).
- The two scheduled `snapshot_healthcheck.yml` runs were not inspected; a completeness warning is expected at 67% < 70%.
- `AGENTS.md` §3 and `skills/fabric-adapter/SKILL.md` still use `fabric/notebooks/` paths (superseded by `ADR-003` once accepted).
- `docs/LEARNING_GUIDE.md` has no Phase 1.6 section.
- Weekday snapshot sizes were measured in Christmas week; re-measure in mid-January.

---

## 9. Record index

| Date | Record | Author |
| :-- | :-- | :-- |
| 2026-12-21 | [T1 — trains cadence gate](worklog/2026-12-21-T1-trains-cadence-gate.md) | Claude Fable 5.2 |
| 2026-12-21 | [T2 — licence, README, attribution](worklog/2026-12-21-T2-license-readme-attribution.md) | Claude Fable 5.2 |
| 2026-12-21 | [T3 — entry files, Session Handoff](worklog/2026-12-21-T3-entry-files-session-handoff.md) | Claude Fable 5.2 |
| 2026-12-21 | [T6 — apply `LL-009` / `LL-010`](worklog/2026-12-21-T6-apply-ll009-ll010-guardrails.md) | Claude Fable 5.2 |
| 2026-12-21 | [T7 step 1 — `ADR-003`](worklog/2026-12-21-T7-step1-adr-003-engine-layout.md) | Claude Fable 5.2 |
| 2026-12-21 | [Handover protocol](worklog/2026-12-21-handover-protocol.md) | Claude Fable 5.2 |
| 2026-12-21 | [Merge of T3 and the handover protocol into `main`](worklog/2026-12-21-merge-T3-handover-into-main.md) | Claude Fable 5.2 |
| 2026-12-21 | [Merge of T2 and T6 into `main`](worklog/2026-12-21-merge-T2-T6-into-main.md) | Claude Fable 5.2 |
| 2026-12-21 | [T1 — cross-model review (Gemini 4 Neon)](worklog/2026-12-21-T1-review-gemini-4-neon.md) | Gemini 4 Neon (High) |
| 2026-12-21 | [T1 — fixes after review R1](worklog/2026-12-21-T1-review-fixes.md) | Claude Fable 5.2 |

Earlier phases (0, 1, 1.5, 1.6) predate this protocol; their history is in `docs/DEVLOG.md`, `docs/LESSONS_LEARNED.md` and the ADRs.
