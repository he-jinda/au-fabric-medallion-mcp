# ADR-002: Static GTFS Cadence, Station-to-Corridor Join Rule & Peak Sampling Observability

- **Status**: Accepted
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

### 2.2 Deterministic Station → Weather Corridor Join Rule (Haversine Nearest Centroid)
- Every station in `dim_station_scd2` with valid `(latitude, longitude)` is deterministically mapped to one of the 4 Sydney Open-Meteo corridor centroids using **Haversine great-circle distance**:
  - `SYD_CBD` (`-33.8688, 151.2093`)
  - `SYD_PARRAMATTA` (`-33.8151, 151.0011`)
  - `SYD_HORNSBY` (`-33.7025, 151.0994`)
  - `SYD_CAMPBELLTOWN` (`-34.0650, 150.8142`)
- **Distance Guardrail**: Apply `MAX_CORRIDOR_DISTANCE_KM = 45.0`.
  - If `min_distance_km <= 45.0`: assign the nearest `corridor_code`.
  - If `min_distance_km > 45.0` (e.g., Intercity fringe stops outside Greater Sydney): assign `corridor_code = "OUTSIDE_SYD_CORRIDORS"` so distant regional stations never contaminate Sydney weather correlations.
  - Persist `distance_to_corridor_km` on `dim_station_scd2` for analytical transparency.
- **Why Haversine Nearest Centroid over Route-Based Mapping?** Major interchange stations (Central, Redfern, Strathfield, Parramatta) serve 4–8 lines simultaneously, creating arbitrary tie-breaks in route-based assignment; physical rainfall and wind correlate directly with station coordinates.

### 2.3 Peak 30-Minute Sampling Cadence & Final Observed Delay Semantics
- Upgrade live TfNSW capture (`tfnsw_trains_extractor` + `tfnsw_hazards_extractor`) from 3x/day to **11x/day** across a **60-day target window**:
  - **AM Peak**: Every 30 minutes (`07:07, 07:37, 08:07, 08:37, 09:07` AEDT / `06:07–08:07` AEST) — 5 runs.
  - **PM Peak**: Every 30 minutes (`16:37, 17:07, 17:37, 18:07, 18:37` AEDT / `15:37–17:37` AEST) — 5 runs.
  - **Daily Reconciliation**: `23:07` AEDT / `22:07` AEST — 1 run (also triggers daily Open-Meteo `incremental`, and on Sundays triggers weekly Static GTFS).
- Use off-`:00` minute triggers (`:07`, `:37`) to avoid GitHub Actions top-of-hour cron queue spikes.
- Keep `silver_train_delays` merge key as `(trip_id, stop_id, snapshot_ts_utc)` (retaining full snapshot progression). In Gold (`fact_train_delays` / `vw_rain_vs_train_delay_impact`), derive **final observed delay** per `(trip_id, stop_id)` using `ROW_NUMBER() OVER (PARTITION BY trip_id, stop_id ORDER BY snapshot_ts_utc DESC) = 1`, distinguishing final realised arrival delay from early forecast snapshots.

### 2.4 True Bronze Replayability, Run Manifests & Freshness Monitoring
- **Raw Payload Archiving**: Ephemeral TfNSW extractors persist gzipped raw payloads (`_raw_payloads/<table_name>/ingestion_date=YYYY-MM-DD/*.{pb,geojson,stops_routes.json}.gz`) alongside Bronze Parquet. Open-Meteo does not archive raw JSON because Open-Meteo Archive API is natively replayable on demand.
- **Run Manifests**: `BaseExtractor` writes a `< 1 KB` JSON manifest to `_manifests/ingestion_date=YYYY-MM-DD/<table_name>_<batch_id>.json` for **every** execution (`SUCCESS`, `EMPTY`, and `FAILED`), enabling direct ingestion into Phase 2 `audit_pipeline_runs`.
- **Freshness Health Check**: Add `.github/workflows/snapshot_healthcheck.yml` running daily to assert that `data-snapshots` received a fresh commit within the last 24 hours and report any `FAILED` manifests.

### 2.5 v1 Scope Alignment (`Service Alerts` Deferred to v2)
- Defer `Sydney Trains Service Alerts (v2, Protobuf)` explicitly to v2 alongside AEMO in `docs/PLAN.md` so Section 2 endpoints match Section 4 Bronze/Silver/Gold schemas 1-to-1 with zero orphaned specifications.

---

## 3. Consequences & FinOps Impact

- **Estimated Git Storage Footprint (Based on Measured Live Snapshot Sizes)**:
  - Measured live off-peak baseline on `data-snapshots`: Trains Parquet `34 KB`, Hazards Parquet `143 KB`.
  - Projected peak-adjusted average (Trains + Hazards Parquet + `.gz` raw payloads + manifests): ~`350–450 KB/run` × `11 runs/day` ≈ **`4–5 MB/day`** (~`130–150 MB` over 30 days, ~`260–300 MB` over 60 days — comfortably below GitHub's 1 GB soft limit).
- **Trade-Off**: Every 30 minutes captures 2–5 observations per peak train trip without creating the 1,200+ binary commits of a 15-minute cadence. For production multi-year retention, `BaseExtractor.output_root` swaps directly to ADLS Gen2 / OneLake Files with zero parser changes.
