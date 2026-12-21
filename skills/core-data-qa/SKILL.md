---
name: core-data-qa
description: Platform-agnostic Data Engineering SOP covering Medallion architecture, Zero Silent Drops Quarantine governance, idempotent MERGE patterns, UTC timezone discipline, secret hygiene, and read-only QA verification. Reusable across Fabric, Snowflake, Databricks, and BigQuery.
---

# Core Data Engineering & QA Skill (Platform-Agnostic)

## 1. Non-Negotiable Engineering Guardrails
- **Read-Only AI/MCP Enforcement**: Any local or remote QA MCP server MUST remain strictly read-only. NEVER expose or execute DDL/DML (`DROP`, `DELETE`, `TRUNCATE`, `UPDATE`, `ALTER`) through AI inspection tools.
- **Secret Hygiene**: API keys, tokens, and connection strings MUST be loaded strictly from environment variables (`.env` locally, encrypted CI/CD Secrets in cloud). NEVER hardcode credentials, print raw `Authorization` headers in logs, or commit `.env`.
- **Zero Silent Drops**: Invalid or malformed records MUST NEVER be silently filtered out. Route all rejected rows to a dedicated `silver_quarantine` table with `source_table`, `raw_payload_json`, `rule_failed`, `batch_id`, and `quarantined_ts_utc`.
- **Idempotency First**: All Silver and Gold writes MUST use `MERGE` (Upsert) on explicit composite business keys. Re-running the same batch multiple times MUST produce zero duplicate rows.
- **Period-Scoped Identifiers**: Before de-duplicating, merging, or windowing on a source identifier (`ROW_NUMBER`, `MERGE`, `DISTINCT ON`), confirm its uniqueness scope. If it can recur across periods (service days, billing cycles, batches), the partition or key MUST include the period key (e.g., `service_date`). Name metrics by what is actually measured (e.g., `latest_observed_delay`, not `final_delay`, when the value is still a prediction).
- **Evidence-Based Rule Acceptance**: Any mapping, classification, threshold, or join rule (geographic assignment, bucketing, bounds, fuzzy matching) MUST be executed against real or representative sample data before it is marked Accepted. Record the resulting distribution and named boundary cases (both should-include and should-exclude) in the ADR or PR, and encode those boundary cases as regression tests.
- **State-Driven Scheduling (Fail-Open)**: Decide whether to run or skip a source from persisted run state (e.g., the last completed run manifest), never from which trigger fired or from wall-clock assumptions about the schedule. If that state cannot be read, fail open and run.
- **Timezone Discipline**: Store all primary event keys and audit timestamps in **UTC (`*_utc`)**. Preserve local timezone timestamps (`*_local` / `tz_name`) solely for reporting to prevent Daylight Saving Time (DST) overlap failures. When using Python `zoneinfo` for UTC-to-local conversions, always pin `tzdata` in project dependencies so Windows local dev and Linux CI/cloud Spark runtimes produce identical DST transitions.
- **Repository Hygiene**: Never commit raw data snapshots or local database binaries to `main`. Route automated snapshots to an isolated data branch or external object storage.

---

## 2. Universal Medallion & Naming Conventions
- **Bronze Layer (Append-Only System of Record)**:
  - Naming: `raw_<source_system>_<grain>` (named after source for lineage).
  - Partitioning: `ingestion_date=YYYY-MM-DD`.
  - Mandatory audit columns: `_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`.
  - Rule: Zero business transformations; preserve raw payload for replayability. Compute `_raw_payload_hash` as SHA-256 of the raw API response payload (maximising Parquet dictionary/RLE compression while retaining full provenance), and never silently drop malformed or partial entities during Bronze parsing — emit nullable fields/flags so Silver Quarantine performs 100% of rejection accounting.
  - Rule: Store each raw payload exactly once per layer — when the raw response is archived as a file, do not also keep a per-row copy of it in the parsed table. Before optimising storage, measure size per column and per file rather than guessing.
- **Silver Layer (Cleansed, Conformed & Governed)**:
  - Naming: `silver_<business_domain>_<grain>` (decoupled from upstream vendor name).
  - Mandatory governance tables: `silver_quarantine` and `audit_pipeline_runs`.
- **Gold Layer (Analytics Star Schema)**:
  - Dimensions: `dim_<entity>` or `dim_<entity>_scd2` (with surrogate key `<entity>_sk`, `valid_from_utc`, `valid_to_utc`, `is_current`).
  - Facts: `fact_<business_domain>_<grain>`.
- **Code Quality**: PEP8 compliant Python, explicit type hints, modular functions, and zero hardcoded local absolute paths.

---

## 3. Universal Pre-Promotion QA Checklist
Before promoting any pipeline change to Gold or opening a Pull Request, execute these checks in order:

1. **Row-Count Reconciliation**:
   - Verify `Bronze Batch Count == Silver Accepted Count + Quarantine Count` independently per source.
   - Any discrepancy greater than `0` is a blocking failure.
2. **Quarantine Verification**:
   - Confirm synthetic anomaly injection (`--inject-anomalies` in CI) and real-world dirty records are accurately routed to `silver_quarantine` with exact `rule_failed` tags.
3. **Schema Drift Check**:
   - Compare incoming schema against defined data contracts (`src/quality/contracts.py`); flag unexpected columns or breaking type changes.
4. **Idempotency & Edge-Case Tests**:
   - Run `pytest` and verify: double-run idempotency, NULL key handling, within-batch deduplication (keep latest `_ingestion_ts_utc`, quarantine duplicates), DST boundary transitions, and SCD Type 2 `is_current` integrity.
5. **QA Summary Output**:
   - Report a concise table (`Source`, `Bronze`, `Silver`, `Quarantine`, `Quarantine Rate %`, `Test Status`) before requesting human approval.

---

## 4. Self-Improvement Loop
- After completing every phase, review `docs/LESSONS_LEARNED.md`.
- If a recurring, platform-agnostic bug or edge case was discovered, propose **1–2 concise guardrail additions** to this file and apply upon user confirmation.
- **Lessons become tests, not just prose**: Every lesson that can be expressed as an assertion MUST ship with a regression test (or a named pending test in its `LESSONS_LEARNED` entry if the code does not exist yet). Prose rules can be skipped by the next agent; a failing test cannot.
- **Independent review catches blind spots**: The authoring agent rarely finds its own blind spots. Major designs (ADRs, Silver/Gold logic) are reviewed by a different AI model and validated against real data before acceptance.
- **Skill hygiene (prune, don't only append)**: At each phase end, merge duplicate rules, rewrite or delete superseded ones, and keep this file concise. A longer skill is not a better skill — contradictions and noise make agents perform worse.

### Applied Guardrail Upgrades
- `[Phase 1 / LL-002]` Pin `tzdata` whenever Python `zoneinfo` is used so Windows local dev and Linux CI/Fabric compute identical IANA DST offsets.
- `[Phase 1 / LL-003 & LL-004]` Compute `_raw_payload_hash` at raw HTTP response payload level (Parquet dictionary compression + provenance) and preserve partial/malformed entities with nullable fields/flags in Bronze so Silver Quarantine owns 100% of rejection accounting.
- `[Pre-Phase 2 / LL-007]` Evidence-Based Rule Acceptance — execute mapping/classification/threshold rules on real data, record distribution + boundary cases, encode them as regression tests.
- `[Pre-Phase 2 / LL-008]` Period-Scoped Identifiers — include the period key when de-duplicating or merging on identifiers that recur across periods; name metrics by what is measured.
- `[Phase 1.6 / LL-009]` Store each raw payload exactly once per layer; measure size per column/file before optimising storage.
- `[Phase 1.6 / LL-010]` State-Driven Scheduling (Fail-Open) — run/skip decisions come from persisted run state, not trigger identity or wall-clock assumptions.
