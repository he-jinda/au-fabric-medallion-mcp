---
name: core-data-qa
description: Platform-agnostic Data Engineering SOP covering Medallion architecture, Zero Silent Drops Quarantine governance, idempotent MERGE and batch-replace patterns, UTC timezone discipline, secret hygiene, and read-only QA verification. Reusable across Fabric, Snowflake, Databricks, and BigQuery.
---

# Core Data Engineering & QA Skill (Platform-Agnostic)

## 1. Non-Negotiable Engineering Guardrails
- **Read-Only AI/MCP Enforcement**: Any local or remote QA MCP server MUST remain strictly read-only. NEVER expose or execute DDL/DML (`DROP`, `DELETE`, `TRUNCATE`, `UPDATE`, `ALTER`) or free-form file-export SQL through AI inspection tools.
- **Secret Hygiene**: API keys, tokens, and connection strings MUST be loaded strictly from environment variables (`.env` locally, encrypted CI/CD Secrets in cloud). NEVER hardcode credentials, print raw `Authorization` headers in logs, or commit `.env`.
- **Zero Silent Drops**: Invalid or malformed records MUST NEVER be silently filtered out. Route every rejected row to a dedicated quarantine table with `source_table`, `raw_payload_json`, `rule_failed`, batch identifier, and `quarantined_ts_utc`.
- **Idempotency First**: Business Silver and Gold tables MUST use `MERGE` (Upsert) on explicit, non-null composite business keys (deduplicating valid rows deterministically within each incoming batch before `MERGE`, and resolving cross-batch updates by latest ingestion timestamp). Quarantine and pipeline-audit tables — where rejected records may carry `NULL` business keys (`NULL = NULL` is false in SQL) — MUST NEVER rely on nullable business-key `MERGE`; persist them via atomic per-batch replace (including zero-reject batches) or a guaranteed non-null surrogate key. Re-running any batch MUST produce zero duplicate rows.
- **Period-Scoped Identifiers**: Before de-duplicating, merging, or windowing on a source identifier (`ROW_NUMBER`, `MERGE`, `DISTINCT ON`), confirm its uniqueness scope. If it can recur across periods (service days, billing cycles, batches), the partition or key MUST include the period key (e.g., `service_date`). Name metrics by what is actually measured (e.g., `latest_observed_delay`, not `final_delay`, when the value is still a prediction).
- **Evidence-Based Rule Acceptance**: Any mapping, classification, threshold, or join rule (geographic assignment, bucketing, bounds, fuzzy matching) MUST be executed against real or representative sample data before it is marked Accepted. Stratify null-rate and distribution checks across key record subtypes so filters do not introduce selection bias. For a numeric threshold, state what each kind of error costs and test at least two alternative values before fixing it. Record resulting distributions and named boundary cases (both should-include and should-exclude) in the ADR or PR, and encode those boundary cases as regression tests.
- **State-Driven Scheduling (Fail-Open)**: A configured schedule is a request, not a measurement — before any metric, threshold, or grain depends on a sampling cadence, measure the delivered cadence from persisted run records over at least one full cycle, and state a numeric trigger for the fallback. Decide whether to run or skip a source from persisted run state (e.g., the last completed run manifest), never from trigger identity or wall-clock assumptions. If that state cannot be read, fail open and run: every fail-open path MUST raise a warning, and monitoring MUST enforce an upper bound as well as a lower bound.
- **Timezone Discipline**: Store all primary event keys and audit timestamps in **UTC (`*_utc`)**, and pin SQL engine sessions explicitly to `UTC` so implicit date/hour casts on `TIMESTAMPTZ` behave identically across local workstations and cloud/CI runners. Preserve local timezone representations (`*_local` / `tz_name`) solely for reporting to prevent Daylight Saving Time (DST) overlap failures. When using Python `zoneinfo` for UTC-to-local conversions, always pin `tzdata` in project dependencies.
- **Repository Hygiene**: Never commit raw data snapshots or local database binaries to `main`. Route automated snapshots to an isolated data branch or external object storage.

---

## 2. Universal Medallion & Naming Conventions
- **Bronze Layer (Append-Only System of Record)**:
  - Naming: `raw_<source_system>_<grain>` (named after source for lineage).
  - Partitioning: `ingestion_date=YYYY-MM-DD`.
  - Mandatory audit columns: `_source_system`, `_ingestion_ts_utc`, `_batch_id`, `_raw_payload_hash`.
  - Provenance & Zero-Drop Parsing: Preserve raw payloads for replayability without business transformations. Compute `_raw_payload_hash` as SHA-256 of the raw API response payload (maximising Parquet dictionary/RLE compression while retaining full provenance), and never silently drop malformed or partial entities during Bronze parsing — emit nullable fields/flags so Silver Quarantine performs 100% of rejection accounting.
  - Storage Discipline: Store each raw payload exactly once per layer — when the raw response is archived as a file, do not also keep a per-row copy of it in the parsed table. Before optimising storage, measure size per column and per file rather than guessing.
- **Silver Layer (Cleansed, Conformed & Governed)**:
  - Naming: `silver_<business_domain>_<grain>` (decoupled from upstream vendor name), accompanied by dedicated quarantine and pipeline-audit governance tables.
- **Gold Layer (Analytics Star Schema)**:
  - Dimensions: `dim_<entity>` or `dim_<entity>_scd2` (with surrogate key `<entity>_sk`, `valid_from_utc`, `valid_to_utc`, `is_current`).
  - Facts: `fact_<business_domain>_<grain>`.
- **Code Quality**: PEP8 compliant Python, explicit type hints, modular functions, and zero hardcoded local absolute paths.

---

## 3. Universal Pre-Promotion QA Checklist
Before promoting any pipeline change to Gold or opening a Pull Request, execute these checks in order:

1. **Per-Batch Row-Count Reconciliation**:
   - Verify `bronze_batch_rows == rows_offered_to_merge + rows_quarantined` independently per batch from separate sources (raw Bronze input vs. accepted output vs. persisted quarantine table), plus `distinct_accepted_keys == silver_rows` at table level to accommodate legitimate cross-batch key re-deliveries.
   - Any discrepancy greater than `0` is a blocking failure.
2. **Quarantine Verification**:
   - Confirm synthetic anomaly injection in CI and real-world dirty records route accurately to the quarantine table with exact `rule_failed` tags.
3. **Schema Drift Check**:
   - Compare incoming schemas against the executable data-contract specification; flag unexpected columns or breaking type changes.
4. **Idempotency & Edge-Case Tests**:
   - Run automated tests verifying double-run idempotency, NULL-key quarantine replay, deterministic within-batch deduplication of valid rows (e.g., by source row ordinal when batch ingestion timestamps are uniform), cross-batch `MERGE` precedence, DST boundary transitions, and SCD Type 2 `is_current` integrity.
   - Large tables need joins on equal keys. A range or a flag in the join condition can make the engine compare every row with every row, which small test data does not show: filter before the join, or use an `ASOF` join for the latest earlier row. Assert this on the query plan, not on run time.
   - Test changed input as well as replayed input: a corrected batch or a stricter rule leaves no stale accepted rows, and a lost input file stops the run instead of deleting its rows.
5. **QA Summary Output**:
   - Report a concise table (`Source`, `Bronze`, `Silver`, `Quarantine`, `Quarantine Rate %`, `Test Status`) before requesting human approval.

---

## 4. Self-Improvement Loop
- After completing every phase, review the engineering lessons-learned log.
- If a recurring, platform-agnostic bug or edge case was discovered, propose **1–2 concise guardrail refinements** to this file and apply upon human lead confirmation.
- **Lessons become tests, not just prose**: Every lesson that can be expressed as an assertion MUST ship with a regression test (or a named pending test if the target module does not exist yet). Prose rules can be skipped by the next agent; a failing test cannot.
- **Independent review catches blind spots**: The authoring agent rarely finds its own blind spots. Major designs (ADRs, Silver/Gold logic, data contracts) are reviewed by a different AI model and validated against real data before acceptance.
- **Skill hygiene (prune, don't only append)**: At each phase end, merge related upgrades into existing rules, delete superseded text, and keep this file concise and free of project-specific paths.
