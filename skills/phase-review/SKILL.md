---
name: phase-review
description: End-of-phase health check for this repository. Use when a phase in docs/PLAN.md is finished, before the next one starts, or when the project lead asks for a full check. Checks data, code, plan, architecture and skills, fixes what is safe, and hands the result to a different AI model for review.
---

# Phase Review

Run this when the last task of a phase is merged, and before work on the next phase starts. Work on a new branch from `main`.

## 1. Check
1. **Data**: failed or missing captures, gaps, duplicates, freshness, and growth against the plan.
2. **Code**: run every test; recompute the key tables with separate SQL on real data; look for silent data loss and exposed secrets. Then measure time and memory on the volume expected at the end of the project: copies of the captures with shifted dates and batch ids.
3. **Plan and architecture**: compare `docs/PLAN.md`, the ADRs, `README.md` and `AGENTS.md` with what the code does. Test the assumptions of the next phase on real data.
4. **Skills**: merge duplicate rules, remove outdated ones, and add only lessons backed by evidence.
5. **Efficiency and new technology**: measure the slowest steps first. Read official pages, note the date, and adopt a tool only when it solves a measured problem.

## 2. Fix
- Fix defects, outdated text and slow steps on the branch, each defect with a regression test.
- Do not change frozen files, accepted ADRs, the scope of v1 or the engine. Propose these to the project lead. Skill edits on the branch are proposals until the lead approves them.
- Reproduce every finding before calling it a defect.

## 3. Review by a different AI model
- Send the diff and a self-contained brief to a different model: what changed, what to check, how to run the tests, and what was not verified. Ask for `Must fix` / `Should fix` / `Note` with evidence, and give the reviewer a read-only way to query the real data.
- When a command-line tool can run that model, start it directly, in a new conversation, on an isolated copy without a remote. Allow only the commands it needs, never skip permission checks, and check the quota first. If it cannot run now, give the project lead a ready-to-paste prompt.
- Reproduce its findings, fix the valid ones, and ask for one recheck in the same conversation. If findings remain after that recheck, take them to the project lead.

## 4. Report
Give the project lead the results, the diff, the open decisions and what was not verified. Commits, pushes, merges, ADR changes and skill changes always need the lead's approval.
