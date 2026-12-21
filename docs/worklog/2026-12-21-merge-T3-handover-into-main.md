# Work Record — Merge of T3 and the Handover Protocol into `main`

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: The project lead's instruction on 2026-12-21 to merge `docs/t3-entry-files-session-handoff` into `main` and push, so that the handover documents take effect on `main`.
- **Branch / base / commit**: `main` fast-forwarded from `d06af87` to `6646d4c` (no merge commit). The follow-up that updates `docs/HANDOVER.md` and writes this record is a separate docs-only commit on `main`: see `git log -- docs/worklog/2026-12-21-merge-T3-handover-into-main.md`.
- **Status**: Merge pushed (`origin/main` reached `6646d4c`). The follow-up docs commit was shown to the lead as a diff and approved on 2026-12-21.

## 1. Goal and scope
Put `CLAUDE.md`, `GEMINI.md`, the `AGENTS.md` changes, `docs/HANDOVER.md` and `docs/worklog/` on `main`, so every agent starting from `main` loads the live handover. Only this one branch; T1, T2, T6 and T7 step 1 are not part of it.

## 2. Starting state and evidence
- `origin/main` = `d06af87`; `origin/docs/t3-entry-files-session-handoff` = `6646d4c`; working tree clean.
- `git merge-base --is-ancestor origin/main origin/docs/t3-entry-files-session-handoff` succeeded: `main` was an ancestor of the branch, so a fast-forward was possible.
- Commits brought in: `f2ad934`, `6aacf9c`, `6646d4c`.
- The branch is docs only and needed no cross-model review (`docs/HANDOVER.md` §3).

## 3. Steps performed
```bash
git fetch origin --prune
git checkout main
git merge --ff-only docs/t3-entry-files-session-handoff
git diff --name-only d06af87 HEAD | grep -cE '^(\.github/|src/|tests/|data/)'   # 0
pytest tests/test_pipeline.py -q                                                # 20 passed
git push origin main                                                            # d06af87..6646d4c
git ls-remote origin refs/heads/main                                            # 6646d4c
```
Then, in the working tree on `main` (not yet committed when this record was written): `docs/HANDOVER.md` (header, §3, §5, §6, §7, §9), `AGENTS.md` §7, the status lines of the T3 and handover-protocol records, one sentence in `docs/worklog/README.md`, and this record.

## 4. Files changed
| File | Change | Why |
| :-- | :-- | :-- |
| (merge) 11 files, +834 / −5 relative to `d06af87` | `AGENTS.md`, `CLAUDE.md`, `GEMINI.md`, `docs/HANDOVER.md`, `docs/worklog/*` | Contents of the T3 branch |
| (follow-up) `docs/HANDOVER.md`, `AGENTS.md` §7, three worklog files, this record | State after the merge | `AGENTS.md` §5.7 |

## 5. Decisions and rationale
- **Fast-forward, no merge commit**: `main` had not moved, the project history is linear so far, and a fast-forward leaves `main` identical to the reviewed branch tip.
- **The remote branch was not deleted**: deleting branches was not asked for.
- **The handover update is a separate commit shown to the lead first**, not folded into the push: the lead approved merging the branch as it was, and standing rule 2 requires a diff and approval for every commit.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` on `main` @ `6646d4c` → **20 passed**.
- `git ls-remote origin refs/heads/main` → `6646d4c`, equal to local `HEAD`.
- No path under `.github/`, `src/`, `tests/` or `data/` changed between `d06af87` and `6646d4c` (count 0).
- `git merge-tree --write-tree` of `main` @ `6646d4c` with each of T1, T2, T6 and T7 → **clean** in all four.

## 7. Not verified / known limits
- GitHub's rendering of `docs/HANDOVER.md` and its relative links was not checked in a browser (links were checked by script before the merge).
- Whether Claude Code, Gemini CLI or Antigravity now load `docs/HANDOVER.md` automatically from `main` is still untested.
- `AGENTS.md` §3 on `main` does not mention T3 or the handover protocol yet (execution queue item E3).
- The four unmerged branches were cut from `d06af87` and do not contain the handover files; an agent that checks one out must read `docs/HANDOVER.md` from `origin/main`.

## 8. How to review
```bash
git fetch origin
git log --oneline d06af87..origin/main
git diff --stat d06af87 origin/main
```
Confirm that only documentation changed and that `docs/HANDOVER.md` §3 matches `git for-each-ref refs/remotes/origin`.

## 9. How to continue
Follow `docs/HANDOVER.md`: review queue R1 / R2, then the merge queue (T2, T6, T1, T7), then the execution queue.

## 10. Rollback
`git revert` the three commits on `main` (`6646d4c`, `6aacf9c`, `f2ad934`) in that order. Do not reset or force-push `main`.
