# Work Record — T6: Apply the `LL-009` and `LL-010` Guardrails to `core-data-qa`

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: `docs/proposals/2026-12-21-handoff-to-code.md` task T6 (the file is on the T1 branch). The project lead approved **both** guardrails on 2026-12-21.
- **Branch / base / commit**: `docs/t6-apply-ll009-ll010-guardrails` from `main` @ `d06af87`; commit `78d887c` (2 files, +14 / −3)
- **Status**: **Merged into `main`** with merge commit `a52fb99` on 2026-12-21 (see `2026-12-21-merge-T2-T6-into-main.md`). No cross-model review required (docs only; the rules were already reviewed as proposals in Phase 1.6).

## 1. Goal and scope
`LL-009` and `LL-010` in `docs/LESSONS_LEARNED.md` each proposed a guardrail "pending approval". T6 writes the approved rules into `skills/core-data-qa/SKILL.md` and marks the lessons as applied, following the skill-hygiene rule in `AGENTS.md` §5.4 (merge duplicates, prune, do not only append). Docs only.

## 2. Starting state and evidence
- `LL-009` (Phase 1.6): the hazards Parquet stored the full raw properties JSON per row although the raw response was also archived as `.geojson.gz`; removing the column took the file from 147.7 KB to 16.3 KB.
- `LL-010` (Phase 1.6): hourly hazards was first designed from which cron entry fired; GitHub's best-effort scheduling made that unreliable, and it was replaced by a gate that reads the last run manifest (`src/ingestion/cadence.py`) and fails open.
- `skills/core-data-qa/SKILL.md` had no rule for either, and its "Applied Guardrail Upgrades" list was out of chronological order.

## 3. Steps performed
1. Created the branch from `main`.
2. `skills/core-data-qa/SKILL.md`:
   - §1 (core principles): added **State-Driven Scheduling (Fail-Open)** after "Evidence-Based Rule Acceptance".
   - §2 (Bronze layer): added a sub-rule — store each raw payload exactly once per layer; measure size per column and per file before optimising.
   - "Applied Guardrail Upgrades": moved the `LL-003 & LL-004` entry into chronological position and added the `LL-009` and `LL-010` entries.
3. `docs/LESSONS_LEARNED.md`: changed the "Target Skill … pending approval" lines of `LL-009` and `LL-010` to "Applied to …", and appended a section "Applied Skill Guardrail Upgrades (Phase 1.6 — Approved & Merged)".
4. Edits were made with a script that detects each file's newline style and writes it back unchanged (the repository uses `core.autocrlf=true`, so working-tree files can be CRLF).
5. `pytest tests/test_pipeline.py -q` → 20 passed; diff shown; committed and pushed after approval.

## 4. Files changed
| File | Change | Why |
| :-- | :-- | :-- |
| `skills/core-data-qa/SKILL.md` | +2 rules; applied-list reordered and +2 entries | The approved guardrails |
| `docs/LESSONS_LEARNED.md` | 2 status lines changed; 1 section appended | Close the learning loop |

Exact rule text now in the skill:
- "**State-Driven Scheduling (Fail-Open)**: Decide whether to run or skip a source from persisted run state (e.g., the last completed run manifest), never from which trigger fired or from wall-clock assumptions about the schedule. If that state cannot be read, fail open and run."
- "Rule: Store each raw payload exactly once per layer — when the raw response is archived as a file, do not also keep a per-row copy of it in the parsed table. Before optimising storage, measure size per column and per file rather than guessing."

## 5. Decisions and rationale
- **Both rules went into `core-data-qa`, not `fabric-adapter`**: neither depends on Fabric.
- **The scheduling rule is a core principle; the payload rule is a Bronze sub-rule** — the first applies to any orchestrator, the second only to the raw layer.
- **Rules are worded generically** (no GitHub Actions or TfNSW specifics), so the skill stays platform-agnostic; the specifics remain in the lessons.
- **`LL-011` was not applied**: it is on the T1 branch, its guardrail is still pending the lead's approval, and it overlaps the `LL-010` rule (if approved, merge it into that rule instead of adding a new one).

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` → **20 passed** (no code changed).
- `git ls-remote origin` → branch tip `78d887c`, matching local.
- Merge simulation with T1, T2, T3 and T7: clean in every pair. The merged tail of `docs/LESSONS_LEARNED.md` (T1 appends `LL-011`, T6 appends the applied section) was inspected and reads correctly. An earlier prediction in the authoring session that T1 and T6 would conflict there was wrong and was corrected.
- Existing regression tests already cover both rules: the five `test_cadence_*` tests (state-driven gate, fail-open) and `test_tfnsw_hazards_geojson_extract_archives_raw_gz_and_preserves_dirty_rows`, which asserts `raw_properties_json` is absent when the raw archive is on.

## 7. Not verified / known limits
- The skill's frontmatter `description` was not changed; whether it still describes the content well was not assessed.
- No new test was added in T6 (the rules are covered by Phase 1.6 tests).

## 8. How to review
```bash
git fetch origin
git diff main...origin/docs/t6-apply-ll009-ll010-guardrails
```
Check that each rule is general enough to apply to another project, that neither duplicates an existing rule, and that `LL-009` / `LL-010` point to the right skill section.

## 9. How to continue
- Merge into `main` (no review gate).
- When the lead decides on `LL-011`: if approved, extend the "State-Driven Scheduling" rule (do not add a second scheduling rule) and add an applied-list entry.

## 10. Rollback
Do not merge, or `git revert 78d887c` after merge.
