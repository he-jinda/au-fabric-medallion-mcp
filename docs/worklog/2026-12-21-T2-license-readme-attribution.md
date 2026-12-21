# Work Record — T2: Licence, Third-Party Data Attribution and `README.md`

- **Date**: 2026-12-21 (AEDT)
- **Author**: Claude Code — Claude Fable 5.2 (`claude-fable-5-2`)
- **Task source**: `docs/proposals/2026-12-21-handoff-to-code.md` task T2 (the file is on the T1 branch). The project lead chose the **MIT** licence for the code.
- **Branch / base / commit**: two places —
  - `docs/t2-license-readme` from `main` @ `d06af87`; commit `263cda2` (3 files, +181)
  - `data-snapshots`: commit `aba5351` on top of `2a73702` (`README.md` only, +38 / −3)
- **Status**: Both pushed. `docs/t2-license-readme` was **merged into `main`** with merge commit `e6f243d` on 2026-12-21 (see `2026-12-21-merge-T2-T6-into-main.md`); no cross-model review was required for it. `aba5351` is live on `data-snapshots`, and the automated capture `324e8e5` (2026-12-20T23:43:45Z) landed on top of it, so the scheduled workflow was not disturbed.

## 1. Goal and scope
The repository is public and republishes third-party data on `data-snapshots`, but had no licence, no attribution and no `README.md`. T2 adds all three. Docs only: nothing under `.github/workflows/`, `src/` or `bronze/` may be touched (handoff working rules 2 and 3).

## 2. Starting state and evidence
- `main` had no `LICENSE` and no `README.md`.
- `data-snapshots` had a 3-line `README.md` with no source or licence information.
- Licence facts were read from the official pages on 2026-12-21 (handoff working rule 5 — not from memory):

| Source | What the page says | Where |
| :-- | :-- | :-- |
| Open-Meteo | API data is under **CC BY 4.0**; attribution to Open-Meteo is required; the free API is for **non-commercial** use | `https://open-meteo.com/en/licence`, `https://open-meteo.com/en/terms` |
| TfNSW Open Data Hub | Data is licensed under **CC BY 4.0** unless a dataset says otherwise | `https://opendata.transport.nsw.gov.au/datalicence` |
| TfNSW Open Data Hub Terms (3-page PDF linked from the licence page) | clause 4(b): CC BY 4.0; clause 6(c): no use of TfNSW logos or trade marks; clause 6(d): attribute the source and do not imply endorsement | PDF read page by page as screenshots |
| The four TfNSW dataset pages used here | each shows "Creative Commons Attribution" (no version number on the dataset page) | dataset pages on the Hub |

- The handoff's licence URL (`…/data-licence`) returns 404; the correct path is `/datalicence` (found through the site footer).

## 3. Steps performed
1. Created `docs/t2-license-readme` from `main`.
2. Read the licence pages above in the built-in browser. The Terms PDF could not be read as text (a page-text tool does not read PDFs and a plain fetch got HTTP 403), so it was read from screenshots.
3. Wrote `LICENSE` (standard MIT text; copyright line uses the name in the repository's git config, year 2026).
4. Wrote `README.md` (sections: Business Question, Architecture, Current Status, Capture Schedule — Scheduled vs Actually Delivered, Repository Layout, Local Commands, Data Sources & Licences).
5. Added one line (`├── LICENSE`) to the tree in `docs/PLAN.md` §3.
6. Ran `pytest tests/test_pipeline.py -q` → 20 passed; showed the diff; committed and pushed after the lead's approval.
7. `data-snapshots` README, done in a **temporary git worktree** outside the project so the main checkout never switched to the data branch:
   ```bash
   git fetch origin data-snapshots
   git worktree add <scratch>/snap-wt data-snapshots
   cd <scratch>/snap-wt && git pull --rebase origin data-snapshots
   # edit README.md only
   git add README.md && git commit -m "docs(snapshots): add data sources, licences and attribution to README"
   git push origin data-snapshots          # succeeded on the first attempt
   cd - && git worktree remove <scratch>/snap-wt
   ```
8. Verified with `git diff --stat 2a73702 aba5351` that only `README.md` changed.

## 4. Files changed
| File (branch) | Change | Why |
| :-- | :-- | :-- |
| `LICENSE` (`docs/t2-license-readme`) | New, MIT | Lead's decision |
| `README.md` (`docs/t2-license-readme`) | New, 159 lines | Entry page for hiring managers; licence and attribution |
| `docs/PLAN.md` (`docs/t2-license-readme`) | +1 tree line | Blueprint sync |
| `README.md` (`data-snapshots`) | Replaced the 3-line stub: branch purpose, layout, sources, licences, attribution | The data is what is being republished, so attribution must sit beside it |

## 5. Decisions and rationale
- **Code and data are licensed separately.** MIT covers the code only; the README states that the snapshots remain under their sources' CC BY 4.0 terms.
- **Attribution wording**: "Contains data sourced from Transport for NSW (TfNSW Open Data Hub), licensed under CC BY 4.0." and "[Weather data by Open-Meteo.com](https://open-meteo.com/)" (the form Open-Meteo asks for). Both READMEs also state what was changed (parsed to Parquet, audit columns added), that neither provider endorses the project, and that the data comes with no warranty — the elements CC BY 4.0 attribution requires.
- **No TfNSW or Open-Meteo logos** anywhere (Terms clause 6(c)).
- **Open-Meteo non-commercial note** is stated explicitly, because a portfolio repository could be forked for commercial use.
- **Architecture diagram** is Mermaid: solid lines for what exists, dashed for planned, so the README does not overstate progress.
- **Capture table shows scheduled vs delivered** (20 of 30 on Sunday 20 Dec, median gap 56 min) instead of only the designed schedule — it is the honest state and it is the motivation for T1.

## 6. Verification evidence
- `pytest tests/test_pipeline.py -q` on `docs/t2-license-readme` → **20 passed** (no code changed).
- `git ls-remote origin` → `docs/t2-license-readme` = `263cda2`, matching local.
- `git diff --stat 2a73702 aba5351` → `README.md | 41` only; `bronze/` untouched.
- `git log origin/data-snapshots` → `324e8e5` (automated, 6 files) is the child of `aba5351`; `git diff aba5351 origin/data-snapshots -- README.md` is empty.
- Merge simulation (`git merge-tree --write-tree`) of T2 with T1, T3, T6 and T7: clean in every pair.

## 7. Not verified / known limits
- **TfNSW Acceptable Use Policy and Privacy Policy were not read.** If the Acceptable Use Policy restricts redistribution frequency or bulk republication, the `data-snapshots` branch may need a change.
- Dataset pages say "Creative Commons Attribution" without a version; version 4.0 comes from the Hub-level licence page and Terms.
- The copyright holder's name was taken from git config; the lead was asked to confirm the spelling and raised no objection.
- The Mermaid diagram was not rendered on github.com (it was checked for syntax only).
- This is an engineering reading of licence pages, not legal advice.

## 8. How to review
```bash
git fetch origin
git diff main...origin/docs/t2-license-readme
git show origin/data-snapshots:README.md
```
Check: (1) every licence statement against the pages in section 2; (2) that the README's status table and capture numbers match `AGENTS.md` §3 and the T1 record; (3) that nothing claims a feature that does not exist yet; (4) the Mermaid diagram renders on GitHub.

## 9. How to continue
- Merge `docs/t2-license-readme` into `main` (no review gate).
- After T1 is merged and 24 h of data exist, **replace the capture table** in `README.md` with re-measured figures and remove the "fix in review" note.
- At merge time, tick the Phase 1.6 follow-up "add `LICENSE` + data attribution + `README.md`" in `AGENTS.md` §3.
- Read the TfNSW Acceptable Use Policy and record the outcome here or in a new record.

## 10. Rollback
- `main` side: do not merge, or `git revert 263cda2` after merge.
- `data-snapshots` side: in a temporary worktree, `git pull --rebase`, `git revert aba5351`, push. Never reset or force-push that branch — automated commits sit on top.
