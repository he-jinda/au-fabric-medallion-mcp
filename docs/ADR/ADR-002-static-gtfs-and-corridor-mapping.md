# ADR-002: Static GTFS Cadence, Station-to-Corridor Join Rule & Peak Sampling Observability

- **Status**: Accepted — *Revised 2026-12-19 before Phase 2 (§2.2 station-level T-line eligibility, §2.3 service-day partition & `latest_observed_delay` semantics, §2.6 AEST drift; §2.3 continuous daytime cadence, §2.4 hazards Parquet de-duplication & completeness metric, §3 storage after cross-model review of `docs/proposals/2026-12-19-pre-phase2-proposal.md`)*
- **Date**: 2026-12-19
- **Deciders**: Project Lead (`au-fabric-medallion-mcp`)
- **Related Docs**: `docs/PLAN.md`, `docs/ADR/ADR-001-utc-keys-and-snapshot-branch.md`, `skills/core-data-qa/SKILL.md`

---

## 1. Context

Following Phase 1 implementation and architectural peer review, four structural gaps were identified before accumulating 30–60 days of live TfNSW snapshots:

1. **Missing Static GTFS Foundation (`raw_tfnsw_static_stops`)**:
   - Three downstream deliverables depend directly on static stop metadata: Silver Quarantine (`UNMATCHED_STOP_ID`), Gold `dim_station_scd2`, and the Station → Weather Corridor join powering `vw_rain_vs_train_delay_impact`.
   - The statewide `v1/publictransport/timetables/complete/gtfs` bundle exceeds 100 MB zipped (covering all NSW buses/ferries/regional coaches), which is unsuitable for weekly Git snapshot capture.

2. **Undefined Station → Weather Corridor Mapping**:
   - `fact_weather_hourly` is grained by `(corridor_code, event_ts_utc)` across 4 Open-Meteo coordinates (`SYD_CBD`, `SYD_PARRAMATTA`, `SYD_HORNSBY`, `SYD_CAMPBELLTOWN`), whereas `fact_train_delays` is grained by `stop_id`. A deterministic, auditable mapping rule is required before Phase 2 Gold modelling.

3. **GTFS-Realtime Predicted vs. Final Observed Delay & Rainy Sample Size**:
   - In GTFS-R `TripUpdate` feeds, `arrival.delay` for future stops is a *forecast*, not the final realised delay. Capturing only 3 snapshots/day rarely observes the same train trip across multiple intervals and risks too few rainy-peak observations over a single Sydney summer month.

4. **True Bronze Replayability & Zero-Row / Failure Observability**:
   - Storing only `_raw_payload_hash` without raw bytes prevents re-parsing ephemeral TfNSW feeds if a parser defect is later discovered.
   - Skipping Parquet writes on 0-row responses without writing a manifest makes `EMPTY` feeds indistinguishable from missed/failed jobs.

---

## 2. Decisions

### 2.1 Weekly Sydney Trains–Specific Static GTFS (`raw_tfnsw_static_stops`)
- Use TfNSW's mode-specific *"Timetables - For Realtime"* endpoint:
  `https://api.transport.nsw.gov.au/v1/gtfs/schedule/sydneytrains`
- Execute **weekly** (Sunday late evening) via `src/ingestion/tfnsw_static_stops_extractor.py`, extracting `stops.txt` enriched with sorted `route_line` / `route_lines` via `routes.txt` → `trips.txt` → `stop_times.txt`.
- Store compact Bronze Parquet + a gzipped archive of raw `stops.txt` + `routes.txt` (excluding multi-MB `stop_times.txt`), while hashing the full ZIP download into `_raw_payload_hash`.

### 2.2 Deterministic Station → Weather Corridor Join Rule (Station-Level T-Line Eligibility + Haversine Nearest Centroid)

The rule is evaluated at **station level**, never per platform, and applied in this order:

1. **Roll platforms up to stations**: Realtime `stop_id` values reference platforms (`location_type = 0`). Every platform is resolved to its station via `station_id = COALESCE(parent_station, stop_id)`. A `location_type = 0` stop with no `parent_station` is treated as its own station (never dropped, never auto-classified as outside). All platforms of one station therefore always share one `corridor_code`.
2. **Station-level Sydney Trains eligibility**: A station is eligible only if the union of `route_lines` across **all of its platforms** contains at least one Sydney Trains suburban line matching `^T[1-9]$`. Operational labels (`Non Revenue`, `Out Of Service`) and NSW TrainLink Intercity / regional labels (`BMT`, `CCN`, `SCO`, `SHL`, `HUN`, `NRC`, `NRW`, `STH`, `WST`) never confer eligibility on their own.
   - *Why station level*: Central and Strathfield have dedicated Intercity-only platforms (`CCN` / `BMT` / `SCO`). Platform-level evaluation would split one station across `SYD_CBD` and `OUTSIDE_SYD_CORRIDORS`.
3. **Haversine nearest centroid**: Each eligible station is assigned to the nearest of the 4 Open-Meteo corridor centroids by great-circle distance:
   - `SYD_CBD` (`-33.8688, 151.2093`)
   - `SYD_PARRAMATTA` (`-33.8151, 151.0011`)
   - `SYD_HORNSBY` (`-33.7025, 151.0994`)
   - `SYD_CAMPBELLTOWN` (`-34.0650, 150.8142`)
4. **Distance guardrail (safety net)**: If `min_distance_km > MAX_CORRIDOR_DISTANCE_KM = 45.0`, assign `OUTSIDE_SYD_CORRIDORS` even if the station is T-line eligible.
5. **Everything else** (no T-line at station level) → `corridor_code = "OUTSIDE_SYD_CORRIDORS"`, kept in `dim_station_scd2` (Zero Silent Drops) but excluded from weather-correlation analysis.
- Persist `station_id`, `is_sydney_trains_tline`, `distance_to_corridor_km`, and `corridor_code` on `dim_station_scd2` for transparency.

**Why the T-line filter on top of distance?** A distance-only 45 km rule was tested against the live `raw_tfnsw_static_stops` snapshot (`data-snapshots` commit `4f73e54`, 377 stations) and wrongly assigned Intercity stations with materially different coastal / escarpment / mountain weather to Sydney corridors — e.g. `Wollongong` (40.8 km → `SYD_CAMPBELLTOWN`), `Gosford` (38.3 km → `SYD_HORNSBY`), `Springwood` (42.4 km → `SYD_PARRAMATTA`). Simply shrinking the radius to ~25 km would instead drop genuine T1/T5 stations such as `Penrith` (29.1 km) and `Richmond` (33.2 km).

**Validation of the final rule on the same snapshot**: 160 stations in scope (`SYD_PARRAMATTA` 63, `SYD_CBD` 62, `SYD_HORNSBY` 20, `SYD_CAMPBELLTOWN` 15), 217 `OUTSIDE_SYD_CORRIDORS`; maximum in-scope distance 33.2 km (`Richmond`); no T-line station exceeds 45 km; `Central` and `Strathfield` each map wholly to `SYD_CBD`.

**Why nearest centroid rather than route-based corridor assignment?** Major interchanges (Central, Redfern, Strathfield, Parramatta) serve 4–8 lines, which would force arbitrary tie-breaks; rainfall and wind correlate with physical location. T-lines are used only as an **eligibility filter**, not as the assignment key.

### 2.3 Continuous Daytime 30-Minute Sampling Cadence & Latest Observed Delay Semantics
- **Capture window**: live TfNSW capture runs **30x/day** across a **60-day target window (2026-12-18 → ~2027-02-16, after which the schedule is disabled and `data-snapshots` is frozen)**:
  - `06:37` AEDT — pre-peak run that absorbs scheduler delay.
  - `07:07 → 18:37` AEDT every 30 minutes — AM Peak, **midday off-peak**, and PM Peak (24 runs).
  - `19:07, 20:07, 21:07, 22:07` AEDT hourly — evening off-peak (4 runs).
  - `23:07` AEDT — Daily Reconciliation (also triggers daily Open-Meteo `incremental`, and on Sundays UTC the weekly Static GTFS).
- **Why continuous rather than peak-only (supersedes the earlier 11x/day peak-only cadence)**:
  - *Control group*: peak-only data cannot separate a rain effect from a peak effect. Midday and evening snapshots enable a rain/dry × peak/off-peak comparison and add rainy-hour samples.
  - *Measured scheduler behaviour (2026-12-19 AM, first scheduled morning)*: 5 slots scheduled (`20:07–22:07` UTC), 4 runs started (`20:36, 21:12, 22:07, 22:33` UTC) — roughly 30 minutes late with 26–55 minute gaps and one slot not observed. GitHub cron cannot guarantee a precise peak cadence, so the window starts early and samples continuously; a single dropped slot then costs little. Analysis MUST use `snapshot_ts_utc` from the data, never the nominal slot time.
- **Per-source cadence**:
  - **Sydney Trains GTFS-R**: every run (predictions change continuously).
  - **Live Traffic Hazards**: ~hourly. Captured only when the last completed (`SUCCESS`/`EMPTY`) hazards manifest on `data-snapshots` is `>= 45` minutes old (`src/ingestion/cadence.py`, `HAZARDS_MIN_INTERVAL_MINUTES`). The gate is manifest-driven, not tied to which cron fired, so a delayed or dropped slot self-heals on the next run; it fails open (any error ⇒ capture). Hourly is sufficient for `fact_traffic_hazards` (hazard × hour) because incidents carry `created` / `lastUpdated` timestamps. *Stated limitation*: an incident that opens and closes entirely between two captures (< ~60 minutes) may be missed.
- Use off-`:00` minute triggers (`:07`, `:37`) to avoid GitHub Actions top-of-hour cron queue spikes.
- Keep `silver_train_delays` merge key as `(trip_id, stop_id, snapshot_ts_utc)` (retaining full snapshot progression).
- **Service-day-aware latest observation**: GTFS `trip_id` values can recur across service days, so the Gold de-duplication partition MUST include the service date:
  - `service_date = COALESCE(start_date, DATE(event_ts_sydney))` (Sydney local service date when the feed omits `start_date`).
  - `ROW_NUMBER() OVER (PARTITION BY trip_id, service_date, stop_id ORDER BY snapshot_ts_utc DESC) = 1`.
  - Partitioning by `(trip_id, stop_id)` alone would collapse the same scheduled trip from different days into a single row across the 60-day window.
- **Honest delay semantics — `latest_observed_delay`, not "final realised delay"**: With a 30-minute cadence, the latest snapshot for a stop is still a GTFS-R *prediction* made up to ~30 minutes before arrival (and trains may drop passed stops from the feed). Gold therefore exposes:
  - `latest_observed_delay_seconds` — `arrival_delay_seconds` from the latest snapshot above.
  - `prediction_lead_minutes` — `(arrival_time_utc - snapshot_ts_utc)` in minutes for that snapshot.
  - Weather-impact analysis (`vw_rain_vs_train_delay_impact`) filters to `prediction_lead_minutes <= 15` by default and documents the remaining prediction error as a stated limitation.

### 2.4 True Bronze Replayability, Run Manifests & Freshness Monitoring
- **Raw Payload Archiving**: Ephemeral TfNSW extractors persist gzipped raw payloads (`_raw_payloads/<table_name>/ingestion_date=YYYY-MM-DD/*.{pb,geojson,stops_routes.json}.gz`) alongside Bronze Parquet. Open-Meteo does not archive raw JSON because Open-Meteo Archive API is natively replayable on demand.
- **No double storage of raw hazards properties**: Inspection of a live hazards Parquet showed `128 KB` of `147 KB` was a single `raw_properties_json` column duplicating content already held losslessly in the `.geojson.gz`. From 2026-12-19 the hazards Parquet omits that column whenever the raw payload is archived (it is retained automatically if archiving is disabled) and uses ZSTD: `147.7 KB → 16.3 KB` on the same 54-row payload, with all structured columns byte-for-byte identical. *Schema note for Silver*: hazards Bronze files written before this change carry the extra `raw_properties_json` column — read with union-by-name and ignore it; build quarantine `raw_payload_json` from the Bronze row (or replay from `.geojson.gz`).
- **Run Manifests**: `BaseExtractor` writes a `< 1 KB` JSON manifest to `_manifests/ingestion_date=YYYY-MM-DD/<table_name>_<batch_id>.json` for **every** execution (`SUCCESS`, `EMPTY`, and `FAILED`), enabling direct ingestion into Phase 2 `audit_pipeline_runs`.
- **Freshness Health Check**: Add `.github/workflows/snapshot_healthcheck.yml` running daily to assert that `data-snapshots` received a fresh commit within the last 24 hours and report any `FAILED` manifests. It also reports **capture completeness** — completed runs vs scheduled slots per 24 h (30 Trains, ~17 Hazards) — as a warning-level metric and job summary, since scheduler drops are expected and are themselves a reportable data-quality statistic.

### 2.5 v1 Scope Alignment (`Service Alerts` Deferred to v2)
- Defer `Sydney Trains Service Alerts (v2, Protobuf)` explicitly to v2 alongside AEMO in `docs/PLAN.md` so Section 2 endpoints match Section 4 Bronze/Silver/Gold schemas 1-to-1 with zero orphaned specifications.

### 2.6 AEST Cadence Drift (Amends `ADR-001` §3)
- Cron runs in UTC and is anchored to AEDT (`UTC+11`). From the first Sunday in April (AEST, `UTC+10`) every run shifts 1 hour earlier: the 30-minute window becomes `05:37 → 17:37` AEST and the hourly evening runs `18:07 → 22:07` AEST.
  - AM Peak (`07:00–09:30`) stays fully covered at 30 minutes.
  - PM Peak (`16:30–19:00`) is covered at 30 minutes until `18:07`; there is no `18:37` run, the next is `19:07`.
- **v1 impact: none.** The 60-day capture window (from 2026-12-18 to ~2027-02-16) lies entirely within AEDT (AEST begins 2027-04-04).
- **If capture extends past April**: either add AEST-anchored cron lines (+1 hour) gated on the Sydney UTC offset, or accept the drift — `dim_time_hour` classifies peak bands from `event_ts_sydney`, so off-peak runs are labelled correctly, not mis-attributed.

---

## 3. Consequences & FinOps Impact

- **Estimated Git Storage Footprint (measured on live `data-snapshots`, Saturday 2026-12-19 AM peak)**:
  - Trains: Parquet `~64 KB` + `.pb.gz` `~36 KB` ≈ `100 KB` per run (3,493–3,761 rows).
  - Hazards (after de-duplication): Parquet `~16 KB` + `.geojson.gz` `~84 KB` ≈ `100 KB` per capture (previously `~231 KB`).
  - `30 × 100 KB + ~17 × 100 KB + manifests` ≈ **`~4.7 MB/day` on the Saturday baseline**. The baseline was measured on a weekend; applying a `1.3–1.5×` weekday factor to Trains gives **`~5–6 MB/day` ≈ `300–370 MB` over 60 days**, below GitHub's 1 GB soft limit. Re-measure on the first weekday and update this figure.
  - Git history never shrinks when files are deleted, so there is no rolling retention: the branch only grows until the capture window ends, then the schedule is disabled and the branch is frozen (no orphan-squash required at this size).
- **Trade-Off**: Every 30 minutes captures 2–5 observations per train trip (~1,800 commits over 60 days) without the 3,000+ binary commits of a 15-minute cadence. For production multi-year retention, `BaseExtractor.output_root` swaps directly to ADLS Gen2 / OneLake Files with zero parser changes.
