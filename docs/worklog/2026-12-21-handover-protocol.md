# Work Record — Handover Protocol: Work Records and a Live Handover Document

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: Instruction from the project lead on 2026-12-21, after the Session Handoff block was refreshed. In substance: from now on, every part of work ends with a complete, careful record of the steps and the technical detail, so that other AIs can know at any time what was done; and detailed handover instructions and records go into the documents other AIs must read, so that an AI reading them picks up the current progress and reviews or executes accordingly.
- **Branch / base / commit**: `docs/t3-entry-files-session-handoff` (stacked on `6aacf9c`, the T3 Session Handoff work it replaces in part). Commit SHA: see `git log -- docs/HANDOVER.md` — a record cannot contain the hash of the commit that adds it.
- **Status**: Diff shown to the lead, who approved the commit and push on 2026-12-21. Committed as `6646d4c` and **merged into `main`** by fast-forward the same day. No cross-model review required (docs only), but see section 7: the protocol is untested by a second model.

## 1. Goal and scope
Turn the lead's instruction into a standing project rule and apply it retroactively to the five tasks done on 2026-12-21. Docs only. Nothing under `.github/workflows/`, `src/`, `tests/` or `data-snapshots` is touched.

## 2. Starting state and evidence
- The only per-session state was `AGENTS.md` §7: seven bullets, capped at 10 lines by the T3 design. It named the branches and next steps but did not say how the work was done, how it was checked, what was not checked, or how to review it.
- The detail existed only in the authoring chat session, which other agents cannot read.
- `AGENTS.md` §5 required six documentation streams **per phase**; nothing was required per task, although the 2026-12-21 work was five separate tasks inside one phase.
- `AGENTS.md` §2 (mandatory reading) had no document carrying live state.

## 3. Steps performed
1. Checked the real state first (`git fetch`, `git status`, `git ls-remote`, `git log origin/data-snapshots`): working tree clean; branch tips unchanged; a new automated capture `324e8e5` had landed on top of `aba5351`, which closed the open question from the previous handoff.
2. Re-read each task's pushed commit (`git show --stat`), `ADR-003`, `requirements-dev.txt`, the skill diff and the handoff proposal, so the records are written from the repository, not from memory.
3. Wrote `docs/worklog/README.md` (purpose, naming, template, review-record format).
4. Wrote one record per task: T1, T2, T3, T6, T7 step 1, and this one.
5. Wrote `docs/HANDOVER.md` (start-of-session procedure, standing rules, lead decisions, state table, review queue, merge queue, execution queue, items waiting on the lead, unverified items, record index).
6. `AGENTS.md`: §2 — `docs/HANDOVER.md` added as item 2 of the mandatory reading, plus one sentence saying to follow its §1; §5 — the "every session" paragraph replaced by §5.7 "Work Record & Live Handover"; §7 — reduced to a pointer.
7. `CLAUDE.md` and `GEMINI.md`: added an import of `docs/HANDOVER.md`, so tools that honour imports load the live state without being asked.
8. Ran the tests and merge simulations (section 6).

## 4. Files changed
| File | Change | Why |
| :-- | :-- | :-- |
| `docs/HANDOVER.md` | New | The single live document: state + instructions for the next agent |
| `docs/worklog/README.md` | New | Template and rules for records |
| `docs/worklog/2026-12-21-*.md` (6 files) | New | One record per part of work |
| `AGENTS.md` | §2, §5.7, §7 | Makes the protocol mandatory and discoverable |
| `CLAUDE.md`, `GEMINI.md` | +1 import each | Automatic loading |

## 5. Decisions and rationale
- **Two layers, not one.** `docs/HANDOVER.md` is overwritten and always describes the present; `docs/worklog/` is append-only history, one file per part. A single growing file would either go stale or become too long to load every session.
- **`AGENTS.md` §7 kept as a short pointer** rather than removed: tools that load only `AGENTS.md` still see where the state is.
- **Role selection is written into the handover** (`docs/HANDOVER.md` §1 step 3): a different model reviews, the same model executes, and nobody invents work when everything is blocked. This is what lets an agent act without being briefed.
- **Every record has "Not verified" and "How to review" sections.** The review gate is only useful if the reviewer knows where the author's evidence stops.
- **Maintained on `main`, not on task branches** (once this branch is merged): with several unmerged branches, a state file on each branch would conflict and `main` would describe none of them. The first version sits on the T3 branch because it replaces T3's Section 7 design and edits the same lines.
- **Imports in the entry files** make loading automatic in Claude Code and Gemini CLI; other tools get there through `AGENTS.md` §2.
- **The 10-line cap was dropped for the handover** — the lead asked for thoroughness — and kept only for the §7 pointer.
- Rejected: putting everything into `docs/DEVLOG.md` (it is phase-level and STAR-shaped, read "latest phase only"); a per-branch `HANDOVER.md` (conflicts); a database or issue tracker (agents have no shared access to one).

## 6. Verification evidence
All run on 2026-12-21 with the changes in the working tree, before the diff was shown to the lead:

- `pytest tests/test_pipeline.py -q` → **20 passed**.
- **Merge simulation without touching any branch**: the working tree (including the new untracked files) was turned into a throw-away commit object through a temporary index, then merged in memory:
  ```bash
  export GIT_INDEX_FILE="$(pwd)/.git/tmp-index-handover"
  git read-tree HEAD && git add -A && TREE=$(git write-tree)
  TMP=$(git commit-tree "$TREE" -p HEAD -m "tmp: simulation only")
  unset GIT_INDEX_FILE && rm -f .git/tmp-index-handover
  for b in origin/feat/t1-trains-cadence-gate origin/docs/t2-license-readme \
           origin/docs/t6-apply-ll009-ll010-guardrails origin/docs/t7-adr-003-engine-layout origin/main; do
    git merge-tree --write-tree --name-only "$TMP" "$b" >/dev/null && echo "CLEAN $b" || echo "CONFLICT $b"
  done
  ```
  Result: **CLEAN** against T1, T2, T6, T7 and `main`. Merging all four other branches one after another onto it (T2 → T6 → T1 → T7) is also clean, and the resulting `AGENTS.md` contains both this branch's §2 / §5.7 / §7 and T1's Phase 1.7 entry in §3.
- Relative links: a script resolved all 17 relative Markdown links in `docs/HANDOVER.md` and `docs/worklog/*.md`; none is broken.
- `git status --short` → `AGENTS.md`, `CLAUDE.md`, `GEMINI.md` modified; `docs/HANDOVER.md` and `docs/worklog/` new. Nothing else.
- The capture-delivery numbers quoted in the T1 record were re-measured from `data-snapshots` @ `2a73702` while writing it (output is in that record, section 2).

## 7. Not verified / known limits
- **Whether other tools honour the imports** (`@docs/HANDOVER.md` in Claude Code after a reload; `@./docs/HANDOVER.md` in Gemini CLI / Antigravity) was not tested. The fallback is `AGENTS.md` §2, which is plain text.
- Resolved on 2026-12-21 (merged at `6646d4c`): until then, `main` had none of this and an agent starting from `main` saw the old six-item reading list. Task branches cut from `d06af87` still do not contain these files.
- The protocol has not yet been used by a second model; whether the records are sufficient for a real review is unproven until R1 or R2 happens. Reviewers should say in their review record what they had to guess.
- The records for T1–T7 were written after the fact from the commits and the session; commands are given where they were captured exactly, and described in prose where they were not.
- `docs/HANDOVER.md` adds roughly 150 lines to what every session loads.
- Handoff T4 plans to rewrite `AGENTS.md` §2; it must keep `docs/HANDOVER.md` in the list (noted in the execution queue).

## 8. How to review
```bash
git fetch origin
git diff main...origin/docs/t3-entry-files-session-handoff
git diff main...origin/docs/t3-entry-files-session-handoff --stat
```
1. Start a fresh session in your tool on this branch and check that you can answer, without help: what is merged, what you should do next, and how to review T1. Anything you could not find is a finding.
2. Compare `docs/HANDOVER.md` §3 with `git for-each-ref refs/remotes/origin`.
3. Spot-check two records against their commits (`git show --stat <sha>`).
4. Check that no record claims a check that its "Not verified" section contradicts.

## 9. How to continue
- Merge this branch into `main` first (merge queue item 1 in `docs/HANDOVER.md`).
- From then on every agent follows `AGENTS.md` §5.7 at the end of each part.
- The first non-Claude session records whether its entry file loaded `AGENTS.md` and `docs/HANDOVER.md` automatically.

## 10. Rollback
Revert the commit that adds these files. `AGENTS.md` §7 then returns to the 10-line block from `6aacf9c`.
