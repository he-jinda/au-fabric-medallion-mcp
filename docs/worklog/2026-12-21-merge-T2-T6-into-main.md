# Work Record — Merge of T2 and T6 into `main`

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: The project lead's instruction on 2026-12-21 to merge the two branches that need no review, T2 and T6, into `main` (merge queue in `docs/HANDOVER.md` §5).
- **Branch / base / commit**: `main` from `5ffda12` to `a52fb99`: merge commit `e6f243d` (T2, branch tip `263cda2`) and merge commit `a52fb99` (T6, branch tip `78d887c`). The follow-up that updates `docs/HANDOVER.md` and adds this record is a separate docs-only commit: see `git log -- docs/worklog/2026-12-21-merge-T2-T6-into-main.md`.
- **Status**: Both merges pushed (`origin/main` reached `a52fb99`). The follow-up docs commit was shown to the lead as a diff and approved on 2026-12-21.

## 1. Goal and scope
Bring `LICENSE`, `README.md` and the `docs/PLAN.md` tree line (T2) and the applied `LL-009` / `LL-010` guardrails (T6) onto `main`. T1 and T7 step 1 are not part of this: both have open gates.

## 2. Starting state and evidence
- `origin/main` = `5ffda12`; working tree clean; branch tips as listed in `docs/HANDOVER.md` §3 (`263cda2`, `78d887c`).
- Both branches were cut from `d06af87`, and `main` had moved since (T3 and the handover commits), so a fast-forward was not possible.
- Both are docs only with no review gate. Merge simulations with `main` had been clean.

## 3. Steps performed
```bash
git fetch origin --prune
git merge --no-ff origin/docs/t2-license-readme                  # e6f243d
git merge --no-ff origin/docs/t6-apply-ll009-ll010-guardrails    # a52fb99
git diff --stat 5ffda12 HEAD                                     # 5 files, +195 / −3
git diff --name-only 5ffda12 HEAD | grep -cE '^(\.github/|src/|tests/|data/)'   # 0
pytest tests/test_pipeline.py -q                                 # 20 passed
git push origin main                                             # 5ffda12..a52fb99
git ls-remote origin refs/heads/main                             # a52fb99
```
Then, in the working tree on `main` (not committed when this record was written): `docs/HANDOVER.md` (§3, §5, §6, §7, §9), `AGENTS.md` §7, the status lines of the T2 and T6 records, and this record.

## 4. Files changed
| File | From | Change |
| :-- | :-- | :-- |
| `LICENSE` | T2 | New (MIT) |
| `README.md` | T2 | New |
| `docs/PLAN.md` | T2 | +1 tree line |
| `skills/core-data-qa/SKILL.md` | T6 | +2 rules, applied list |
| `docs/LESSONS_LEARNED.md` | T6 | `LL-009` / `LL-010` marked applied, +1 section |

## 5. Decisions and rationale
- **Merge commits (`--no-ff`), not rebase**: the branch commits keep the hashes that the records and the handover already name, and each task stays visible as one unit in `git log --first-parent`.
- **`AGENTS.md` §3 and `docs/DEVLOG.md` were deliberately not updated** to record T2 / T3 / T6 (execution item E3). Checked with `git diff origin/main...origin/feat/t1-trains-cadence-gate -- AGENTS.md`: T1 rewrites the Phase 1.6 line in §3, inserts the Phase 1.7 entry directly after it, and appends to the end of `docs/DEVLOG.md`. Editing those places on `main` now would turn T1's clean merge into a conflict. E3's precondition in the handover was changed to "T1 merged".
- **Remote branches not deleted**: not asked for.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` on `main` @ `a52fb99` → **20 passed**.
- `git ls-remote origin refs/heads/main` → `a52fb99`, equal to local `HEAD`.
- No path under `.github/`, `src/`, `tests/` or `data/` changed between `5ffda12` and `a52fb99` (count 0).
- `git merge-tree --write-tree` of `main` @ `a52fb99` with T1 and with T7 → **clean**; T1 followed by T7 → **clean**.

## 7. Not verified / known limits
- `README.md` and its Mermaid diagram were not viewed on github.com after the merge.
- The capture table in `README.md` still shows the pre-T1 measurement and says the fix is in review — correct for now; execution item E2 replaces it after T1 is merged and measured.
- `AGENTS.md` §3 on `main` still lists "add `LICENSE` + data attribution + `README.md`" as an open Phase 1.6 follow-up although it is done (see section 5 for why; `docs/HANDOVER.md` is the accurate source until E3).
- `docs/PLAN.md` §3 does not list `CLAUDE.md`, `GEMINI.md`, `docs/HANDOVER.md` or `docs/worklog/` (execution item E4).

## 8. How to review
```bash
git fetch origin
git log --oneline --graph 5ffda12..a52fb99
git diff --stat 5ffda12 a52fb99
```
The content of each branch is described in its own record (T2, T6); this merge added nothing beyond them.

## 9. How to continue
`docs/HANDOVER.md`: every execution item is now blocked on review R1 (T1) or on the lead's choice of a Spark environment (D1). The next useful action is a cross-model review of T1 or of `ADR-003`.

## 10. Rollback
`git revert -m 1 a52fb99` (T6) and / or `git revert -m 1 e6f243d` (T2) on `main`. Do not reset or force-push `main`.
