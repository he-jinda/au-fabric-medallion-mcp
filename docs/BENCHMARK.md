# AI Engineering A/B Benchmark: Gemini 4 vs. Claude Opus 5.5

## 1. Benchmark Objective
Evaluate two frontier AI coding agents head-to-head on a realistic, production-grade **Data Engineering** task under identical constraints, skills, and unit tests.

- **Target Deliverable**: the Silver transformation module under `src/` (PySpark + Delta Lake; public entry points fixed by `src/quality/contracts.py`) and its thin Fabric wrapper `fabric/workspace/02_silver_cleanse_quarantine.Notebook/notebook-content.py` — Bronze → Silver idempotent `MERGE` + multi-source `silver_quarantine` routing + `audit_pipeline_runs` logging. Engine, pinned versions and layout: `docs/ADR/ADR-003-transformation-engine-and-fabric-layout.md`.
- **Controlled Variables**:
  - Identical starting commit on `main` (end of Phase 1).
  - Identical onboarding context (`AGENTS.md`, `docs/PLAN.md`, `skills/core-data-qa/SKILL.md`, `skills/fabric-adapter/SKILL.md`).
  - Identical prompt and identical `pytest` acceptance suite (`tests/test_pipeline.py`).
- **Git Branches**:
  - `feat/impl-gemini` (Google Antigravity / Gemini 4)
  - `feat/impl-claude` (Claude Code / Claude Opus 5.5)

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

| Metric | Gemini 4 (`feat/impl-gemini`) | Claude Opus 5.5 (`feat/impl-claude`) | Notes |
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
- **Strengths Observed (Gemini 4)**: _TBD_
- **Strengths Observed (Claude Opus 5.5)**: _TBD_
- **Actionable Rule Upgrades Fed Back to `SKILL.md`**: _TBD_
