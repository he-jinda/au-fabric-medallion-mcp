# ADR-002: Static GTFS Cadence, Station-to-Corridor Join Rule & Peak Sampling Observability

- **Status**: Accepted — *Revised 2026-12-19 before Phase 2 (§2.2 station-level T-line eligibility, §2.3 service-day partition & `latest_observed_delay` semantics, §2.6 AEST drift; §2.3 continuous daytime cadence, §2.4 hazards Parquet de-duplication & completeness metric, §3 storage). **Amendment 2026-12-21 / 2026-12-22 (§2.3 oversampled cron + 20-min trains gate 24 h evaluation & schedule-class `prediction_lead_minutes` stratification `LL-020`, §3 storage projection) `Accepted` by the Project Lead on 2026-12-22 after cross-model reviews R1, R1b and R6.** **Amendment 2026-12-24 (§2.2 road hazards, §2.3 latest published delay, cancelled stops and rain hour, §2.7) `Accepted` by the Project Lead on 2026-12-24 after a cross-model review.** **Amendment 2026-12-30 (§2.2 the first capture of a station decides its eligibility, §2.8) `Accepted` by the Project Lead on 2026-12-30 after a cross-model review.***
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
2. **Station-level Sydney Trains eligibility**: A station is eligible only if, **in the first capture that lists the station** (amendment 2026-12-30), the union of `route_lines` across **all of its platforms** contains at least one Sydney Trains suburban line matching `^T[1-9]$`. Operational labels (`Non Revenue`, `Out Of Service`) and NSW TrainLink Intercity / regional labels (`BMT`, `CCN`, `SCO`, `SHL`, `HUN`, `NRC`, `NRW`, `STH`, `WST`) never confer eligibility on their own.
   - *Why station level*: Central and Strathfield have dedicated Intercity-only platforms (`CCN` / `BMT` / `SCO`). Platform-level evaluation would split one station across `SYD_CBD` and `OUTSIDE_SYD_CORRIDORS`.
   - *Why the first capture* (amendment 2026-12-30, reasons in §2.8): the line labels of a station change with the timetable, and a later timetable must not move a station in or out without a person looking at it. `is_sydney_trains_tline` therefore never changes for a station. When a later capture disagrees for a station within `MAX_CORRIDOR_DISTANCE_KM`, the Gold build stops before it writes anything and names the station (dbt test `assert_station_scope_is_reviewed`). After the decision the station is added to `REVIEWED_STATION_SCOPE` in `src/quality/contracts.py`, and the first capture stands. Moving a station in or out is a change of this rule and needs a new amendment.
3. **Haversine nearest centroid**: Each eligible station is assigned to the nearest of the 4 Open-Meteo corridor centroids by great-circle distance:
   - `SYD_CBD` (`-33.8688, 151.2093`)
   - `SYD_PARRAMATTA` (`-33.8151, 151.0011`)
   - `SYD_HORNSBY` (`-33.7025, 151.0994`)
   - `SYD_CAMPBELLTOWN` (`-34.0650, 150.8142`)
4. **Distance guardrail (safety net)**: If `min_distance_km > MAX_CORRIDOR_DISTANCE_KM = 45.0`, assign `OUTSIDE_SYD_CORRIDORS` even if the station is T-line eligible.
5. **Everything else** (no T-line at station level) → `corridor_code = "OUTSIDE_SYD_CORRIDORS"`, kept in `dim_station_scd2` (Zero Silent Drops) but excluded from weather-correlation analysis.
- **Road hazards** (`fact_traffic_hazards`, amendment 2026-12-24): the nearest corridor centroid by great-circle distance, up to `MAX_CORRIDOR_DISTANCE_KM = 45.0`, otherwise `OUTSIDE_SYD_CORRIDORS`. The T-line rule does not apply, because roads have no train line.
- Persist `station_id`, `is_sydney_trains_tline`, `distance_to_corridor_km`, and `corridor_code` on `dim_station_scd2` for transparency.

**Why the T-line filter on top of distance?** A distance-only 45 km rule was tested against the live `raw_tfnsw_static_stops` snapshot (`data-snapshots` commit `4f73e54`, 377 stations) and wrongly assigned Intercity stations with materially different coastal / escarpment / mountain weather to Sydney corridors — e.g. `Wollongong` (40.8 km → `SYD_CAMPBELLTOWN`), `Gosford` (38.3 km → `SYD_HORNSBY`), `Springwood` (42.4 km → `SYD_PARRAMATTA`). Simply shrinking the radius to ~25 km would instead drop genuine T1/T5 stations such as `Penrith` (29.1 km) and `Richmond` (33.2 km).

**Validation of the final rule on the same snapshot**: 160 stations in scope (`SYD_PARRAMATTA` 63, `SYD_CBD` 62, `SYD_HORNSBY` 20, `SYD_CAMPBELLTOWN` 15), 217 `OUTSIDE_SYD_CORRIDORS`; maximum in-scope distance 33.2 km (`Richmond`); no T-line station exceeds 45 km; `Central` and `Strathfield` each map wholly to `SYD_CBD`.

**Why nearest centroid rather than route-based corridor assignment?** Major interchanges (Central, Redfern, Strathfield, Parramatta) serve 4–8 lines, which would force arbitrary tie-breaks; rainfall and wind correlate with physical location. T-lines are used only as an **eligibility filter**, not as the assignment key.

### 2.3 Continuous Daytime 30-Minute Sampling Cadence & Latest Observed Delay Semantics
- **Capture window and target cadence**: live TfNSW capture targets **30 Sydney Trains captures/day** across a **60-day window (2026-12-18 → ~2027-02-16, after which the schedule is disabled and `data-snapshots` is frozen)**:
  - `06:37` AEDT — pre-peak capture that absorbs scheduler delay.
  - `07:07 → 18:37` AEDT every 30 minutes — AM Peak, **midday off-peak**, and PM Peak (24 captures).
  - `19:07 → 22:07` AEDT at least hourly — evening off-peak (4 captures; up to 8 if every evening slot is delivered, see below).
  - `23:07` AEDT — Daily Reconciliation (also triggers daily Open-Meteo `incremental`, and on Sundays UTC the weekly Static GTFS).
- **Scheduled slots are not delivered runs (measured on `data-snapshots` @ `2a73702`, 2026-12-19 → 2026-12-21)**: with the 30-slot schedule above expressed directly as cron, GitHub Actions started about one run per hour:

  | Sydney day | Trains captures | Capture times (AEDT) |
  | :-- | --: | :-- |
  | Sun 20 Dec (full day) | **20 of 30 (67%)** | 06:59 07:37 08:34 09:04 09:37 10:08 10:58 11:58 12:49 13:44 14:45 15:44 16:40 17:55 18:53 19:43 20:36 21:34 22:32 23:46 |
  | Mon 21 Dec (to 09:50) | 4 | 07:02 07:57 08:50 09:48 |

  Across all 40 intra-day gaps in the first three days: median **56 min**, min 27, max 75; only 4 gaps were ≤ 35 min. The AM Peak (`07:00–09:30`) received **3** snapshots on each of the three mornings instead of the 5 scheduled. Every one of the 90 run manifests was `SUCCESS` — the loss is entirely scheduler delivery, not extractor failure.
- **Oversampled cron + manifest-driven trains gate (amendment 2026-12-21, `Accepted` 2026-12-22)**: cron is no longer treated as the cadence. `scheduled_ingest.yml` schedules **59 slots/day** — every 15 minutes `06:37 → 18:52` AEDT, every 30 minutes `19:07 → 22:37`, plus the `23:07` reconciliation slot — and each run asks the stored run manifests what is due (`src/ingestion/cadence.py`, the same fail-open module as hazards):
  - Sydney Trains is captured only when the last completed (`SUCCESS`/`EMPTY`) trains manifest is `>= 20` minutes old (`TRAINS_MIN_INTERVAL_MINUTES`). The value sits above one slot width (15 minutes), so on-time delivery still yields exactly 30-minute captures, and well below the 30-minute target, so a slot that arrives late captures instead of being skipped; a dropped slot is recovered by the next slot ≤ 15 minutes later. The reconciliation slot and manual dispatch always capture trains.
  - *Why 20 and not 25 (cross-model review R1, finding SF-2 — `docs/worklog/2026-12-21-T1-review-gemini-4-neon.md`)*: the first proposal was 25. The gate runs about 0.7–1.5 minutes before the extractor stamps its manifest, so at 25 the shortest gap delivered so far (26.64 minutes) cleared the gate by only 0.1–1.0 minute. The two errors do not cost the same: an interval that is too high turns a 30-minute gap into about 45 minutes, while one that is too low only adds a capture (~113 KB). A simulation of the 50 daytime slots (2,000 days per scenario; uniform, independent delays — a proxy, not a forecast of GitHub's behaviour) gave, for 25 / 22 / 20 minutes: on time `25.0 / 25.0 / 25.0` captures; 20% of slots dropped and 0–12 minutes late `20.4 / 22.0 / 23.3` captures with `9.3 / 7.4 / 6.4` gaps over 35 minutes; 33% dropped and 0–30 minutes late `17.7 / 19.0 / 19.8` captures. No scenario produced a gap under 20 minutes.
  - The gate runs on the runner's system `python3` straight after the two checkouts; a run where neither trains nor hazards is due skips Python setup, `pip install`, extraction and commit and exits green with no commit.
  - Because the evening slots are every 30 minutes and the gate interval is a flat 20 minutes, evening trains are captured as often as every 30 minutes when delivered (~34 captures/day when every slot is on time, more when slots arrive late; the hard upper bound is ~45/day); the 30/day target is the floor being restored, not a cap.
  - Fail-open is not silent (review R1, finding SF-1): when the gate cannot read the manifests, its CLI fails, or its step fails, the run still captures but raises a `::warning::`. The daily health check also warns when completed captures exceed `MAX_COMPLETENESS_PCT` (150% of target) — a level a gate stuck open reaches (59/30 = 197% trains, 59/17 = 347% hazards) and normal operation does not (at most ~150% trains, ~135% hazards).
  - *24-hour post-merge evaluation (`data-snapshots` @ `c52156a`, `2026-12-21T01:45:35Z` → `2026-12-22T01:45:35Z`, excluding one manual Open-Meteo backfill dispatch)*: GitHub Actions delivered **19 of 30** scheduled Sydney Trains captures (**63%**) and **16 of 17** scheduled Live Traffic Hazards captures (**94%**), with `100%` manifest `SUCCESS` across all sources and daily Open-Meteo incremental landing at `12:56Z`. Across `17` scheduled intra-day gaps, median gap remained **55.6 min** (min **21.2 min**, max **82.7 min**, `2` gaps `<= 35` min) — showing that denser cron alone does not overcome GitHub's ~hourly public-repo scheduler throttling throughout the day. However, when consecutive morning slots did fire 21–40 minutes apart on Tue 22 Dec AEDT, the `20`-minute trains gate captured **4 AM-peak snapshots** (`07:16, 07:37, 08:22, 09:13` vs. `3` on each prior morning) while the `45`-minute hazards gate suppressed redundant hazards writes on `3` post-T1 runs (`0` runs exited with `"Nothing due"` because no two delivered runs were `< 20` min apart).
  - *Decision after 24 h measurement (2026-12-22)*: Retain the native 59-slot + `20`-minute gate (~19–20 scheduled trains captures/day, ~4M Bronze stop observations over 60 days) rather than adding an external `workflow_dispatch` scheduler, because (1) Open-Meteo weather is hourly-grained, (2) 99.1% of regular `SCHEDULED` trains omit `arrival_time_utc` (below), so hourly corridor-level statistical power does not depend on a 15-minute `arrival_time_utc` lead filter, and (3) avoiding third-party `Actions: write` token exposure preserves least-privilege security and FinOps simplicity.
- **Why continuous rather than peak-only (supersedes the earlier 11x/day peak-only cadence)**:
  - *Control group*: peak-only data cannot separate a rain effect from a peak effect. Midday and evening snapshots enable a rain/dry × peak/off-peak comparison and add rainy-hour samples.
  - *Measured scheduler behaviour (2026-12-19 AM, first scheduled morning)*: 5 slots scheduled (`20:07–22:07` UTC), 4 runs started (`20:36, 21:12, 22:07, 22:33` UTC) — roughly 30 minutes late with 26–55 minute gaps and one slot not observed. GitHub cron cannot guarantee a precise peak cadence, so the window starts early and samples continuously; a single dropped slot then costs little. Analysis MUST use `snapshot_ts_utc` from the data, never the nominal slot time.
- **Per-source cadence**:
  - **Sydney Trains GTFS-R**: target every ~30 minutes via the `>= 20`-minute trains gate above (~19–20 scheduled runs/day delivered in practice by GitHub cron, up to 4 captures in the AM Peak).
  - **Live Traffic Hazards**: ~hourly. Captured only when the last completed (`SUCCESS`/`EMPTY`) hazards manifest on `data-snapshots` is `>= 45` minutes old (`src/ingestion/cadence.py`, `HAZARDS_MIN_INTERVAL_MINUTES`). The gate is manifest-driven, not tied to which cron fired, so a delayed or dropped slot self-heals on the next run; it fails open (any error ⇒ capture). Hourly is sufficient for `fact_traffic_hazards` (hazard × hour) because incidents carry `created` / `lastUpdated` timestamps. *Stated limitation*: an incident that opens and closes entirely between two captures (< ~60 minutes) may be missed.
- Use off-`:00` minute triggers (`:07`, `:22`, `:37`, `:52`) to avoid GitHub Actions top-of-hour cron queue spikes.
- Keep `silver_train_delays` merge key as `(trip_id, stop_id, snapshot_ts_utc)` (retaining full snapshot progression).
- **Service-day-aware latest observation**: GTFS `trip_id` values can recur across service days, so the Gold de-duplication partition MUST include the service date:
  - `service_date = COALESCE(start_date, DATE(event_ts_sydney))` (Sydney local service date when the feed omits `start_date`).
  - `ROW_NUMBER() OVER (PARTITION BY trip_id, service_date, stop_id ORDER BY snapshot_ts_utc DESC) = 1`.
  - Partitioning by `(trip_id, stop_id)` alone would collapse the same scheduled trip from different days into a single row across the 60-day window.
- **Honest delay semantics & schedule-class stratification (`latest_observed_delay`, not "final realised delay")**: With ~30–60 minute capture intervals, the latest snapshot for a stop is still a GTFS-R *prediction* (or a retained post-arrival stop on an active trip). Stratified profiling of `229,159` Bronze rows (`99,763` deduplicated `(trip_id, service_date, stop_id)` Gold rows on `data-snapshots` @ `b7b8257`) revealed a critical feed property: TfNSW omits `arrival.time` on **99.1%** of regular `SCHEDULED` trains (`86,703` carry `arrival_delay_seconds`, only `761` carry `arrival_time_utc`), while populating `arrival.time` on **99.6%** of `REPLACEMENT` (trackwork / altered) services (`10,851 / 10,892`). Filtering naively to `prediction_lead_minutes <= 15` would silently discard **99.83%** of regular `SCHEDULED` delay observations (`86,703 → 146`) and leave a sample dominated **89.4% (`2,169 / 2,426`)** by `REPLACEMENT` services. Gold therefore enforces:
  - `latest_observed_delay_seconds` — the latest **published** (non-NULL) `arrival_delay_seconds` per `(trip_id, service_date, stop_id)`; `delay_snapshot_ts_utc` is the snapshot that published it (amendment 2026-12-24, reasons in §2.7).
    - A stop is **cancelled** when the trip's last `CANCELED` message on that service date is later than the stop's latest snapshot, or when that snapshot itself is `CANCELED`. This is decided per stop, because a cancelled trip can return with fewer stops. Delays published before a cancellation are not used.
    - The delay, `delay_snapshot_ts_utc` and `prediction_lead_minutes` are `NULL` when the stop is cancelled or its latest status is `SKIPPED`.
  - `arrival_time_utc` — from the latest snapshot, or from the delay snapshot when the latest one has none. A cancelled or skipped stop never takes an older arrival time.
  - `prediction_lead_minutes` — `(arrival_time_utc - delay_snapshot_ts_utc)` in minutes, `NULL` when the feed gives no arrival time.
  - **On-time rate filter**: a row counts when it has a delay, is not `Non Revenue` or `Out Of Service`, and `arrival_time_utc IS NULL OR prediction_lead_minutes <= 15`. The same filter applies to every on-time figure and to `vw_rain_vs_train_delay_impact`, whatever the schedule class. Rows without a delay stay out: otherwise 74% of the `REPLACEMENT` rows that pass the time filter have no delay, and their share delayed > 5 min reads 5.4% instead of 21.0%.
  - **Weather hour**: the event time of a train is the first of `arrival_time_utc`, `delay_snapshot_ts_utc` and the latest `snapshot_ts_utc` that exists. It joins the weather row with `event_ts_utc <= t < event_ts_utc + 1 hour`, in UTC. This replaces the join on `Australia/Sydney` date and hour, which repeats when daylight saving ends. Using `arrival_time_utc` first keeps stops captured after arrival out of a later weather hour. *Stated limitation*: almost all regular `SCHEDULED` services have no arrival time, so their weather hour can differ from the arrival hour; a trip snapshot lists a median of 9 stops, 90th percentile 23.
  - **Rain hour**: a row of `fact_weather_hourly` describes the hour that starts at `event_ts_utc`. Temperature, humidity and wind speed are the instant values at that time. `rain_mm` is the Open-Meteo `precipitation` labelled exactly `event_ts_utc + 1 hour`; when that row does not exist, `rain_mm` is `NULL`, never 0 and never the value of a later hour. Silver keeps the original Open-Meteo labels.
  - When either value is a forecast, the row is a forecast. `vw_rain_vs_train_delay_impact` uses only rows with `NOT is_forecast AND rain_mm IS NOT NULL`. Hours with 0 mm are used.
  - `trip_schedule_relationship` is exposed in Gold and Power BI so regular `SCHEDULED` services and `REPLACEMENT` trackwork services are never silently conflated.

### 2.4 True Bronze Replayability, Run Manifests & Freshness Monitoring
- **Raw Payload Archiving**: Ephemeral TfNSW extractors persist gzipped raw payloads (`_raw_payloads/<table_name>/ingestion_date=YYYY-MM-DD/*.{pb,geojson,stops_routes.json}.gz`) alongside Bronze Parquet. Open-Meteo does not archive raw JSON because Open-Meteo Archive API is natively replayable on demand.
- **No double storage of raw hazards properties**: Inspection of a live hazards Parquet showed `128 KB` of `147 KB` was a single `raw_properties_json` column duplicating content already held losslessly in the `.geojson.gz`. From 2026-12-19 the hazards Parquet omits that column whenever the raw payload is archived (it is retained automatically if archiving is disabled) and uses ZSTD: `147.7 KB → 16.3 KB` on the same 54-row payload, with all structured columns byte-for-byte identical. *Schema note for Silver*: hazards Bronze files written before this change carry the extra `raw_properties_json` column — read with union-by-name and ignore it; build quarantine `raw_payload_json` from the Bronze row (or replay from `.geojson.gz`).
- **Run Manifests**: `BaseExtractor` writes a `< 1 KB` JSON manifest to `_manifests/ingestion_date=YYYY-MM-DD/<table_name>_<batch_id>.json` for **every** execution (`SUCCESS`, `EMPTY`, and `FAILED`), enabling direct ingestion into Phase 2 `audit_pipeline_runs`.
- **Freshness Health Check**: Add `.github/workflows/snapshot_healthcheck.yml` running daily to assert that `data-snapshots` received a fresh commit within the last 24 hours and report any `FAILED` manifests. It also reports **capture completeness** — completed captures vs capture targets per 24 h (30 Trains, ~17 Hazards; targets, not cron slots, so trains can exceed 100%) — as a warning-level metric and job summary (warning below 70% of target, and above 150% to catch a cadence gate stuck open), since scheduler drops are expected and are themselves a reportable data-quality statistic.

### 2.5 v1 Scope Alignment (`Service Alerts` Deferred to v2)
- Defer `Sydney Trains Service Alerts (v2, Protobuf)` explicitly to v2 alongside AEMO in `docs/PLAN.md` so Section 2 endpoints match Section 4 Bronze/Silver/Gold schemas 1-to-1 with zero orphaned specifications.

### 2.6 AEST Cadence Drift (Amends `ADR-001` §3)
- Cron runs in UTC and is anchored to AEDT (`UTC+11`). From the first Sunday in April (AEST, `UTC+10`) every slot shifts 1 hour earlier: the 15-minute oversampled window becomes `05:37 → 17:52` AEST, the 30-minute evening slots `18:07 → 21:37` AEST, and the reconciliation slot `22:07` AEST.
  - AM Peak (`07:00–09:30`) stays inside the 15-minute window.
  - PM Peak (`16:30–19:00`) is inside the 15-minute window until `17:52` and then has 30-minute slots at `18:07` and `18:37`, so it stays covered at the 30-minute target.
  - The last capture of the day moves from `23:07` to `22:07` local time.
- **v1 impact: none.** The 60-day capture window (from 2026-12-18 to ~2027-02-16) lies entirely within AEDT (AEST begins 2027-04-04).
- **If capture extends past April**: either add AEST-anchored cron lines (+1 hour) gated on the Sydney UTC offset, or accept the drift — `dim_time_hour` classifies peak bands from `event_ts_sydney`, so off-peak runs are labelled correctly, not mis-attributed.

### 2.7 Reasons for the Amendment of 2026-12-24
Measured on `data-snapshots` @ `1ea62eb`, a few days of data: a check of the rules, not a finding about trains or weather.

- **Rain hour**: Open-Meteo defines `precipitation` as the sum of the **preceding** hour, and temperature, humidity and wind speed as instant values ([forecast](https://open-meteo.com/en/docs) and [historical](https://open-meteo.com/en/docs/historical-weather-api) pages, read 2026-12-24). Without the shift, 7,054 of 128,821 train rows (5.5%) get the wrong wet or dry label.
- **Latest published delay**: for `REPLACEMENT` trains the feed clears the delay after the train has passed (7,981 of 8,573 rows in the hour after arrival are empty). The last snapshot alone gives a late share of 2.94%, the latest published delay 3.13%.
- **Cancellation per stop**: trip `203L` on 2026-12-23 had 18 stops, was cancelled, and returned with 7 (6 of the 18 and 1 new). A rule per trip would keep the 12 stops that did not return as delayed trains.
- **Road hazards**: with 45 km, 4 of 168 hazards are outside.

| Alternative | Why not |
| :-- | :-- |
| Correct rain only in the view | Daily totals and weather charts would still be one hour off, and the two would disagree |
| Move the labels in Silver | Silver would no longer match the source |
| Average the rain of two hours | It mixes rain from before and after, and hides short showers |
| Calculate a delay from an arrival time that changed later | The feed does not document that this is the real arrival |

- **Consequence**: `rain_mm` differs by one hour from the Open-Meteo website, and the column description must say so.
- **Not verified**: whether archive and forecast data give the same rain for the same hour, and how far modelled rain differs from rain gauges.

### 2.8 Reasons for the Amendment of 2026-12-30
Measured on `data-snapshots` @ `defed12` (12 days of trains, 4 static captures).

- **What happened**: the static capture of 2026-12-27 12:49 UTC lists `T9` in `route_lines` of 27 Central Coast and Hunter stations, from Cowan (13.9 km from the Hornsby point) to Broadmeadow (104.9 km). 11 of them are within 45 km: Cowan to Lisarow (43.5 km), with Gosford (38.3 km). `routes.txt` did not change. Under the rule of 2026-12-19 these stations moved from `OUTSIDE_SYD_CORRIDORS` to `SYD_HORNSBY`: 34 stop rows got a new version with another corridor, and 171 stations were in scope instead of 160. §2.2 names Gosford as a station that must stay outside.
- **Effect so far**: 2 rows of `fact_train_delays` and 1 row of the rain view, because `CCN` trains are almost missing from the feed since 2026-12-28 (6 trips on that day, none on the next two). Before that, 63 to 96 `CCN` trips a day stopped at Gosford, 70 to 107 trips of all lines. The tests passed: they use the capture of 2026-12-20.
- **With this amendment**, on the same data: 160 stations in scope, the same four counts as in §2.2, maximum distance 33.2 km (`Richmond`). The 72 new stop versions of 2026-12-27 only change `route_line`. No station has two values of `corridor_code` or `is_sydney_trains_tline`. Apart from those 2 rows, `fact_train_delays` is unchanged.

| Alternative | Why not |
| :-- | :-- |
| Keep the rule and state the limit | Gosford trains would get the rain of Hornsby as soon as `CCN` returns |
| Lower the limit from 45 to 35 km | Six of the 11 stations are nearer than 35 km, and Richmond is at 33.2 km |
| Decide by the route of each train | Wollongong and Gosford trains with a T-line route would come in, and a station would have two corridors |
| A fixed list of suburban stations in the contract | 160 stations to maintain by hand; a new station would be outside until someone adds it |

- **Consequence**: a real extension of the suburban network stops the Gold build until a person has looked at it, and needs an amendment to come into scope. A station that first appears in a later capture is decided by that capture.
- **Consequence**: the decision depends on the oldest static capture in Bronze. Bronze is append-only; if the first capture of a station were removed, the next one would decide.
- **What the test does not see**: a station whose position moves across the distance limit or to another corridor, and a platform that moves to another parent station. These change `corridor_code` without a change of lines, as before this amendment. A station in `REVIEWED_STATION_SCOPE` is not reported again.
- **Why the trains are missing**: buses replace trains between Newcastle Interchange and Hornsby from 28 to 30 December 2026, and T9 runs between Hornsby and Central ([TfNSW notice of 15 December 2026](https://transportnsw.info/news/2026/plan-ahead-for-major-road-rail-work-across-sydney-this-summer), read 2026-12-30). On 4 to 8 and 11 to 15 January 2027 `CCN` trains run on a Saturday timetable.
- **Not verified**: why the timetable captured on 2026-12-27 lists `T9` at these stations. The notice does not say that T9 trains run north of Hornsby, so it is probably a label of the trackwork timetable and not a change of the network.

---

## 3. Consequences & FinOps Impact

- **Estimated Git Storage Footprint (measured on live `data-snapshots`, Saturday 2026-12-19 AM peak)**:
  - Trains: Parquet `~64 KB` + `.pb.gz` `~36 KB` ≈ `100 KB` per run (3,493–3,761 rows).
  - Hazards (after de-duplication): Parquet `~16 KB` + `.geojson.gz` `~84 KB` ≈ `100 KB` per capture (previously `~231 KB`).
  - `30 × 100 KB + ~17 × 100 KB + manifests` ≈ **`~4.7 MB/day` on the Saturday baseline**.
  - **First weekday re-measurement (Mon 2026-12-21 AM peak, 4 runs)**: Trains Parquet `67–70 KB` + `.pb.gz` `43–46 KB` ≈ **`113 KB` per run**, i.e. a weekday factor of **`≈ 1.13×`** — well below the `1.3–1.5×` assumed earlier. This was Christmas week; re-check in mid-January.
  - **Actual growth at the delivered cadence**: `10.1 MB` / 272 files on `data-snapshots` @ `2a73702` after the first three days ≈ **`~4 MB/day`** at ~20 trains runs/day.
  - *Units*: per-file sizes in this section are decimal kilobytes (1 KB = 1,000 bytes); branch totals are binary megabytes (1 MB = 1,048,576 bytes). The difference (2–5%) does not change any conclusion here.
  - **Projection with the trains gate (measured 2026-12-22)**: At the confirmed ~19–20 scheduled trains + ~16–17 hazards captures/day (`c52156a`), the 60-day branch trajectory is **`~240–270 MB`** (`~310–355 MB` if GitHub delivers every 30-min target slot, hard upper bound `~445 MB` at 45 trains + 22 hazards/day), comfortably below GitHub's 1 GB soft limit. Surplus oversampled runs add nothing: a run where nothing is due makes no commit.
  - Git history never shrinks when files are deleted, so there is no rolling retention: the branch only grows until the capture window ends, then the schedule is disabled and the branch is frozen (no orphan-squash required at this size).
- **Trade-Off**: At the delivered ~19–20 captures/day, 44% of trip-days are seen once and 44% two to five times (about 1,200 commits over 60 days; hard upper bound ~45/day, 2,700) without the 3,000+ binary commits of an ungated 15-minute cadence. The 59 cron slots cost only Actions runs (free on a public repository), not storage. For production multi-year retention, `BaseExtractor.output_root` swaps directly to ADLS Gen2 / OneLake Files with zero parser changes.
