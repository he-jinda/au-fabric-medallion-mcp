# ADR-001: UTC Primary Keys & Isolated `data-snapshots` Branch Strategy

- **Status**: Accepted — *Amended by `ADR-002` (§2.3 capture cadence, §2.6 AEST cadence drift)*
- **Date**: 2026-12-19
- **Deciders**: Project Lead (`au-fabric-medallion-mcp`)
- **Related Docs**: `docs/PLAN.md`, `skills/core-data-qa/SKILL.md`, `skills/project-sydney-fabric/SKILL.md`

---

## 1. Context

Two foundational engineering challenges emerge immediately in Phase 1 when combining Sydney weather data (Open-Meteo) with Transport for NSW (TfNSW) near-real-time feeds (GTFS-R v2 Protobuf + Live Traffic Hazards GeoJSON):

1. **Sydney Daylight Saving Time (DST) Transitions (`Australia/Sydney`)**:
   - New South Wales observes **AEDT (`UTC+11`)** from the first Sunday in October to the first Sunday in April, and **AEST (`UTC+10`)** for the remainder of the year.
   - During the autumn fall-back transition (first Sunday in April), the local wall-clock hour `02:00–02:59` occurs **twice**. Using local timestamps as primary or `MERGE` keys creates silent collisions or Delta Lake `UnsupportedOperationException: Cannot perform Merge as multiple source matches` failures.
   - During the spring forward transition (first Sunday in October), `02:00–02:59` does not exist locally, breaking contiguous hourly joins if local time is used as the join spine.

2. **30-Day Near-Real-Time Snapshot Accumulation without Polluting `main`**:
   - TfNSW GTFS-R v2 Trip Updates and Live Traffic Hazards are ephemeral live feeds — there is no free historical replay API for arbitrary past snapshots.
   - To build a credible 30-day dataset correlating Sydney rain events with train delays and road incidents at \$0 cloud storage cost (FinOps local-first principle), GitHub Actions must capture and persist compressed Parquet snapshots 3x daily.
   - Committing binary Parquet files directly onto `main` inflates clone times, clutters pull-request diffs, and breaks branch hygiene.

---

## 2. Decision

### 2.1 Strict UTC Keys, Local Reporting Attributes
- **Primary / `MERGE` Keys & Audit Columns**: All event keys (`event_ts_utc`, `snapshot_ts_utc`, `last_updated_ts_utc`) and technical audit columns (`_ingestion_ts_utc`, `quarantined_ts_utc`, `valid_from_utc`, `valid_to_utc`) MUST be stored strictly in **UTC** (timezone-aware UTC timestamps / ISO-8601 `Z`).
- **Reporting Projection**: Local Sydney timestamps (`event_ts_sydney` in `Australia/Sydney`) are derived purely as reporting/analytical attributes (e.g., to classify `AM_PEAK`, `PM_PEAK`, and `OFF_PEAK` in `dim_time_hour`), never as unique keys or `MERGE` join predicates.
- **Open-Meteo Request Parameter**: Always request `timezone=GMT` (UTC) from Open-Meteo Archive and Forecast APIs so raw hourly timestamps arrive unambiguously in UTC before deriving `event_ts_sydney`.
- **TfNSW Epoch Decoding**: Explicitly convert Protobuf `int64` UNIX epoch seconds/milliseconds to UTC `datetime` objects before storing or deriving Sydney local time.

### 2.2 Isolated Orphan `data-snapshots` Branch
- Automated scheduled ingestion (`.github/workflows/scheduled_ingest.yml`) writes compressed Parquet snapshots partitioned by `ingestion_date=YYYY-MM-DD` and commits them **exclusively** to an isolated orphan branch named `data-snapshots`.
- The `main` branch remains strictly code, configuration, tests, and English documentation (`.gitignore` blocks `*.parquet` and `data/*/*` except `.gitkeep`).
- Downstream local or Microsoft Fabric pipelines can fetch snapshot artifacts directly from `data-snapshots` (via `git checkout` / sparse checkout / GitHub archive download) without affecting `main` history.

---

## 3. Consequences

### Positive
- **Zero DST Key Collisions**: Autumn fallback hours remain distinct in UTC (`15:00Z` vs `16:00Z`), guaranteeing deterministic idempotent `MERGE` behaviour across 3+ years of weather backfill and live transport feeds.
- **Zero Cloud Ingestion Cost**: Accumulates 30+ days of real Sydney Trains and Live Traffic snapshots using free GitHub Actions minutes and Git object storage (~1–5 MB/day compressed Parquet).
- **Clean Engineering History**: `main` stays lightweight, fast to clone, and recruiter-friendly with clean code diffs.

### Trade-Offs & Mitigations
- **GitHub Actions Cron Drift across AEDT/AEST**: GitHub Actions `schedule` cron expressions run strictly in UTC and do not auto-adjust for NSW DST.
  - *Mitigation*: Cron triggers are anchored to AEDT (`UTC+11`) peak commute windows (`21:00`, `06:30`, `12:00` UTC ≈ `08:00`, `17:30`, `23:00` AEDT / `07:00`, `16:30`, `22:00` AEST), which still fall cleanly inside Sydney AM Peak (`07:00–09:30`), PM Peak (`16:30–19:00`), and Late Evening Reconciliation year-round. This is explicitly documented in `scheduled_ingest.yml`.
  - *Amendment note (2026-12-19)*: The "year-round inside peak" statement applies only to the original 3x/day schedule above. `ADR-002` §2.3 replaced it (first with an 11x/day peak cadence, then with a 30x/day continuous daytime cadence), whose slots shift 1 hour earlier during AEST; see `ADR-002` §2.6. The original text is retained unchanged as the historical decision record.
- **Git Storage Ceiling**: Git is not an object store for multi-gigabyte lakes.
  - *Mitigation*: Parquet files use Snappy compression and are scoped to a 30–60 day portfolio capture window (< 150 MB total). For production scale (> 1 GB), this branch target swaps cleanly to ADLS Gen2 / OneLake via the same `BaseExtractor` output interface.

---

## 4. Alternatives Considered

| Option | Reason Rejected for v1 |
| :--- | :--- |
| Store raw Parquet in `main` | Bloats repository history and degrades PR/code review clarity. |
| Write directly to Azure Blob / OneLake from GitHub Actions | Introduces recurring Azure storage/egress billing and Service Principal secret overhead during local-first Phase 1. |
| Use `Australia/Sydney` local strings as primary keys | Fails during NSW April DST fallback when local `02:00` repeats. |
