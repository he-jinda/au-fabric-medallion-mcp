# Work Records (`docs/worklog/`)

One detailed record per **part of work** (task, sub-task, review, or phase), written before the part is reported as complete. The purpose is that any AI agent or human can reconstruct exactly what was done, why, how it was checked, and how to review or continue it — without access to the original chat session.

- The live state and the instructions for the next agent are in [`docs/HANDOVER.md`](../HANDOVER.md). It links to these records.
- `docs/DEVLOG.md` remains the phase-level STAR summary. A work record is the task-level technical detail behind it.
- The rule that makes these mandatory is `AGENTS.md` Section 5.

## Naming

`YYYY-MM-DD-<task-id>-<short-slug>.md`, e.g. `2026-12-21-T1-trains-cadence-gate.md`. A review of a task is its own record: `YYYY-MM-DD-<task-id>-review-<reviewer-model>.md`.

## Where they are committed

Work records and `docs/HANDOVER.md` are maintained on `main` as docs-only changes — committed directly or through a short-lived docs branch, as the project lead prefers, and pushed only with the lead's approval like every push — **not** on task branches. `main` must always describe every open branch; if these files lived on task branches they would conflict with each other and `main` would go stale.

One exception: the first set (2026-12-21) was written on `docs/t3-entry-files-session-handoff`, because it replaced that branch's Session Handoff design. It reached `main` by fast-forward merge at `6646d4c`.

## Template

Every record uses these sections, in this order. Write "None" rather than omitting a section.

```markdown
# Work Record — <task-id>: <title>

- **Date**: YYYY-MM-DD (AEDT)
- **Author**: <agent / exact model id>
- **Task source**: <document and item that defined the task; who decided what>
- **Branch / base / commit**: `<branch>` from `<base>` @ `<sha>`; commit(s) `<sha>`
- **Status**: <pushed? merged? what gate is still open?>

## 1. Goal and scope
What the task had to achieve, and what was explicitly out of scope.

## 2. Starting state and evidence
What was true before, with measured numbers and how they were obtained.

## 3. Steps performed
Numbered, in order, with the commands that matter. Include dead ends that changed the design.

## 4. Files changed
Table: file — what changed — why.

## 5. Decisions and rationale
Each non-obvious choice, the alternative rejected, and why.

## 6. Verification evidence
Each check: the command, the result, and what it proves.

## 7. Not verified / known limits
Everything that was assumed, skipped, or could not be run. Be explicit.

## 8. How to review
A checklist with commands and the specific questions a reviewer should try to break.

## 9. How to continue
What happens after this part: merge steps, follow-ups, decision rules.

## 10. Rollback
How to undo it safely.
```

## Review records

A reviewer (a different AI model than the author, per `AGENTS.md` Section 5.6) reports findings as `Must fix` / `Should fix` / `Note`, each with the file and line, the evidence, and a suggested fix. The reviewer does not change the author's branch unless the project lead asks; fixes are made on the task branch by whoever the lead assigns.
