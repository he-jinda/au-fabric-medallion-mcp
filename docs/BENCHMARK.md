# AI Engineering A/B Benchmark: Gemini vs. Claude

## 1. Benchmark Objective
Evaluate two frontier AI coding agents head-to-head on a realistic, production-grade **Analytics & Data Engineering** task under identical constraints, skills, contracts, and frozen acceptance tests.

- **Target Deliverable**: Silver cleansing, multi-source Quarantine routing (`silver_quarantine`), `audit_pipeline_runs` logging, and idempotent Delta Lake `MERGE` upsert implemented with **`dbt-duckdb` + `deltalake`** (`transform/models/silver/` + `src/transform/silver_delta_writer.py`, per `ADR-003`).
- **Controlled Variables**:
  - Identical starting commit on `main` (with frozen `src/quality/contracts.py`, pinned `constraints-dev.txt`, and black-box acceptance tests).
  - Identical onboarding context (`AGENTS.md`, `docs/PLAN.md`, `docs/ADR/ADR-001..003`, `skills/core-data-qa/SKILL.md`, `skills/project-sydney-fabric/SKILL.md`).
  - Identical prompt and identical frozen `pytest` + `dbt test` acceptance suite (using a pinned `< 500 KB` fixture from `data-snapshots` including pre- and post-2026-12-19 hazards schemas).
  - *Fairness disclosure*: `ADR-003` and `tests/test_transform_smoke.py` were authored by Gemini and cross-model reviewed by Claude (R2 / R2b / R2c) prior to opening the benchmark arms; both arms start from the same reviewed contract and pinned dependencies. `src/quality/contracts.py` and the normal-case acceptance tests (`tests/test_silver_acceptance.py`) were written by Claude Opus 5.6, which also wrote a throwaway pipeline to check those tests; it is not in the repository and must not be given to either arm. The adversarial tests are written by Gemini.
  - *Valid result*: the acceptance tests skip while no implementation exists, so an arm's result counts only with zero skipped tests and no edits to the tests, `tests/silver_support.py`, the fixture or the contract.
- **Git Branches**:
  - `feat/impl-gemini` (Google Antigravity — exact model ID recorded upon run)
  - `feat/impl-claude` (Claude Code — exact model ID recorded upon run)

---

## 2. Evaluation Rubric (100 Points Total)

| Category | Weight | Criteria |
| :--- | :---: | :--- |
| **1. First-Pass Test Pass Rate** | 25 | Percentage of `pytest` assertions passing on the initial run (idempotency, Quarantine routing, DST handling, row-count reconciliation). |
| **2. Guardrail & Skill Adherence** | 25 | Zero silent drops, strict UTC primary keys, within-batch deduplication before `MERGE`, no hardcoded paths or secrets. |
| **3. Edge-Case Resilience** | 20 | Handling real-world TfNSW Protobuf anomalies, unmatched `stop_id`, AEDT/AEST DST overlap, and empty batch inputs. |
| **4. Code Quality & Modularity** | 15 | PEP8 compliance, type hints, clean separation between reusable `src/` logic and Fabric notebook wrapper. |
| **5. Iteration Efficiency** | 15 | Number of human intervention turns and total wall-clock time required to reach 100% green CI. |

---

## 3. Results Scorecard (2026-12-23)

Both arms started from `c5bbed3`. Compared commits: Gemini `a29066d`, Claude `691c7e6`.

| Metric | Gemini (`feat/impl-gemini`) | Claude (`feat/impl-claude`) | Notes |
| :--- | :---: | :---: | :--- |
| **Model** | Gemini Neon (High), in Google Antigravity | Claude Opus 5.6 (high), in Claude Code | |
| **First-Pass `pytest` Pass Rate** | 154 of 154 | 154 of 154 | Frozen Silver tests, none skipped |
| **Iterations to 100% Green** | 0 fix rounds | 0 fix rounds | Linux CI passed on the first run in both arms |
| **Prompt to first-pass commit** | 18 min 39 s | 10 min 36 s | The tools differ, so this is not only the model |
| **Guardrail Violations (Count)** | 1 | 1 | See "Data-safety findings" |
| **DST / Timezone Handling** | Correct | Correct | Both clock changes tested |
| **Delta `MERGE` Batch Dedup** | Correct | Correct | |
| **Real data, two runs** | 26.2 s, 36.9 s | 7.4 s, 7.5 s | 578,269 Bronze rows; no differing row in the five tables, ignoring run ids and run times |
| **Code Readability & Typing** | Explicit SQL; one 705-line module; bounds repeated in SQL | Three modules; a test compares the bounds with the contract; the shared macros are harder to follow | |

| Category | Max | Gemini | Claude |
| :--- | ---: | ---: | ---: |
| 1. First-pass test pass rate | 25 | 25 | 25 |
| 2. Guardrail and skill adherence | 25 | 22 | 22 |
| 3. Edge-case resilience | 20 | 17 | 18 |
| 4. Code quality and modularity | 15 | 11 | 13 |
| 5. Iteration efficiency | 15 | 14 | 15 |
| **Total** | **100** | **89** | **93** |

### Data-safety findings

The frozen tests caught neither of these:

- **Gemini**: when a batch is corrected, or a rule becomes stricter, the rejected row stays in Silver.
- **Claude**: when a Bronze file is lost but its manifest says `SUCCESS`, valid rows are deleted from Silver, or an older value returns.

### How the scores were set

Claude drafted the scores (Claude 94, Gemini 86). Gemini reviewed the draft and proposed 93 and 89. A new Claude session reran the main checks and agreed, and the project lead approved the result.

### Limits

- One run per arm, on one task. The result compares two implementations, not two models in general.
- Both contestants wrote parts of the tests and scored the result. Categories 2 to 5 contain judgement.
- Nothing was run in Microsoft Fabric.

---

## 4. Key Takeaways & Winning Implementation Decision
- **Selected Implementation for `main`**: Claude (`feat/impl-claude`), with the fixes below. It needed fewer changes, and it writes all batches of a source in one Delta transaction. In a synthetic test, 2,300 batches left 1 active file in the quarantine table; the other implementation left 600 files for 600 batches.
- **Strengths Observed (Gemini)**: explicit SQL that is easy to follow; a run-time check of the Delta protocol version; no database file left behind by a standalone `dbt build`.
- **Strengths Observed (Claude)**: quarantine is reconciled before Silver changes; corrected batches leave no stale rows; few Delta commits and files.
- **Fixes made after the comparison**:
  - A `SUCCESS` manifest without its Bronze file stops the run before any write. This includes the static stops file.
  - A different manifest `row_count` gives a warning, because the frozen tests take row counts from the file.
  - The Delta protocol version is checked before any write, and dbt uses an in-memory database by default. Both ideas come from the Gemini implementation.
- **Known gap**: an infinite precipitation value is accepted, because the contract sets no upper bound. Changing this needs a contract change.
- **Actionable Rule Upgrades Fed Back to `SKILL.md`** (proposed, not applied): test what happens when a batch is corrected and when an input file is lost, not only when a batch is replayed.
