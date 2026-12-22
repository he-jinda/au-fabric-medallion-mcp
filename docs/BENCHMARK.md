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

## 3. Results Scorecard *(Populate in Phase 2)*

| Metric | Gemini (`feat/impl-gemini`) | Claude (`feat/impl-claude`) | Notes |
| :--- | :---: | :---: | :--- |
| **First-Pass `pytest` Pass Rate** | _TBD_ | _TBD_ | |
| **Iterations to 100% Green** | _TBD_ | _TBD_ | |
| **Guardrail Violations (Count)** | _TBD_ | _TBD_ | |
| **DST / Timezone Handling** | _TBD_ | _TBD_ | |
| **Delta `MERGE` Batch Dedup** | _TBD_ | _TBD_ | |
| **Code Readability & Typing** | _TBD_ | _TBD_ | |
| **Total Score (/100)** | _TBD_ | _TBD_ | |

---

## 4. Key Takeaways & Winning Implementation Decision *(Populate in Phase 2)*
- **Selected Implementation for `main`**: _TBD_
- **Strengths Observed (Gemini)**: _TBD_
- **Strengths Observed (Claude)**: _TBD_
- **Actionable Rule Upgrades Fed Back to `SKILL.md`**: _TBD_
