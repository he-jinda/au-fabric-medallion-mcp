# Capture Schedule — Scheduled vs Actually Delivered

Sydney Trains trip updates and Live Traffic hazards are ephemeral feeds with no historical replay API, so GitHub Actions captures them into the `data-snapshots` branch over a 60-day window (2026-12-18 → ~2027-02-16).

**Latest measurement** (19 to 25 December 2026, seven complete days): 138 of 210 planned train captures arrived (66%), 17 to 21 a day. The table below is an earlier measurement, up to 22 December.

| Source | Scheduled & Gated | Delivered (measured) |
| :-- | :-- | :-- |
| Sydney Trains GTFS-R | 59 oversampled cron slots/day (`06:37–23:07` AEDT), gated at `>= 20` min since last capture (target 30/day) | **19–20 scheduled captures/day (63–67%)** — median intraday gap 55.6 min (min 21.2, max 82.7); up to **4 snapshots** in the `07:00–09:30` AM Peak when consecutive slots fire ≥ 20 min apart |
| Live Traffic Hazards | ~hourly (captured when the last completed capture is `>= 45` min old) | **16–17 scheduled captures/day (94–100%)**, in line with the ~hourly target (redundant closer runs suppressed by the 45-min gate) |
| Open-Meteo weather | 3-year backfill + daily incremental (`past_days=2`) | **106,080 contiguous hourly corridor keys** (`2023-12-13` → `2026-12-21`, 0 missing dates); daily incremental runs delivered |
| Static GTFS stops | Weekly (Sunday) | Weekly runs delivered (1,213 stops / 377 stations) |

Measured from the persisted run manifests on `data-snapshots` at commit `c52156a` (2026-12-18 → 2026-12-22, including the full 24-hour post-oversampling evaluation window). Every manifest across all four sources has status `SUCCESS`: the gap between the 30/day trains target and the ~19–20/day delivered rate reflects GitHub Actions' public-repo cron throttling (~hourly during most daytime/evening hours), not extractor failure. Because Open-Meteo weather is hourly-grained and ~19–20 daily runs accumulate ~4M stop observations across peak and off-peak control hours over 60 days, the project retains native GitHub scheduling rather than exposing write tokens to an external cron service (see `ADR-002` §2.3). All downstream analysis joins on actual `snapshot_ts_utc` / `arrival_time_utc`, never nominal slot times.
