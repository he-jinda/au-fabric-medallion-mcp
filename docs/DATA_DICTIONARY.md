# Data Dictionary

Every table, column and Power BI measure of the lakehouse: what one row is, what a value means, and where its limits are.

- **Source of truth**: names, types and keys come from [`contracts.py`](../src/quality/contracts.py) (Silver) and [`gold_contracts.py`](../src/quality/gold_contracts.py) (Gold); measures come from the [Power BI model](../fabric/README.md). `tests/test_data_dictionary.py` fails when a name, type, key, limit or formula on this page differs from them.
- **Figures** on this page were measured on the captures up to 2026-12-25 20:35 UTC (`data-snapshots` @ `ffaabe2`). Trains cover only eight days, so the figures describe the data and are not findings.

**Contents**: [Tables](#tables-at-a-glance) · [Star schema](#star-schema) · [Key definitions](#key-definitions) · [Gold](#gold-tables) · [Silver](#silver-tables) · [Quarantine and audit](#quarantine-and-audit) · [Bronze](#bronze-files) · [Power BI measures](#power-bi-measures) · [Known limits](#known-limits)

## Tables at a glance

| Table | Layer | One row is | Rows |
| :-- | :-- | :-- | --: |
| [`dim_date`](#dim_date) | Gold | a Sydney calendar day, July 2023 to June 2027 | 1,461 |
| [`dim_time_hour`](#dim_time_hour) | Gold | a half hour of the day | 48 |
| [`dim_corridor`](#dim_corridor) | Gold | a weather corridor, or everything outside | 5 |
| [`dim_station_scd2`](#dim_station_scd2) | Gold | a version of a platform or station | 1,213 |
| [`fact_weather_hourly`](#fact_weather_hourly) | Gold | a corridor and hour | 106,464 |
| [`fact_train_delays`](#fact_train_delays) | Gold | a train trip, service day and stop | 235,479 |
| [`fact_traffic_hazards`](#fact_traffic_hazards) | Gold | a road hazard and hour | 2,194 |
| [`vw_rain_vs_train_delay_impact`](#vw_rain_vs_train_delay_impact) | Gold | a train stop with the weather of its hour | 183,785 |
| [`silver_weather_hourly`](#silver_weather_hourly) | Silver | a corridor and hour | 106,464 |
| [`silver_train_delays`](#silver_train_delays) | Silver | a train trip, stop and capture | 529,486 |
| [`silver_traffic_hazards`](#silver_traffic_hazards) | Silver | a hazard and its update | 404 |
| [`silver_quarantine`](#silver_quarantine) | Silver | a source row that failed a check | 18,836 |
| [`audit_pipeline_runs`](#audit_pipeline_runs) | Audit | a capture of a source | 275 |

All 13 tables are Delta tables. Bronze is a set of Parquet files, [described below](#bronze-files).

**Conventions**

- A name that ends in `_utc` is a time in UTC. `date_key` and `time_key` are the Sydney day and half hour of the row.
- `long` is a 64-bit whole number and `double` a decimal number. `timestamp` always has a time zone, because Power BI Direct Lake cannot read one without.
- **Empty** says whether the column may be NULL. A missing measurement, such as a delay or rain, is never replaced with 0.
- Names that begin with `_` describe the capture and not the train, hazard or weather.

## Star schema

```mermaid
erDiagram
    audit_pipeline_runs ||--o{ silver_quarantine : "_batch_id"
    dim_corridor ||--o{ fact_weather_hourly : "corridor_code"
    dim_corridor ||--o{ fact_traffic_hazards : "corridor_code"
    dim_corridor ||--o{ dim_station_scd2 : "corridor_code"
    dim_date ||--o{ fact_weather_hourly : "date_key"
    dim_date ||--o{ fact_traffic_hazards : "date_key"
    dim_date ||--o{ fact_train_delays : "date_key"
    dim_date ||--o{ vw_rain_vs_train_delay_impact : "date_key"
    dim_station_scd2 ||--o{ fact_train_delays : "station_sk"
    dim_station_scd2 ||--o{ vw_rain_vs_train_delay_impact : "station_sk"
    dim_time_hour ||--o{ fact_weather_hourly : "time_key"
    dim_time_hour ||--o{ fact_traffic_hazards : "time_key"
    dim_time_hour ||--o{ fact_train_delays : "time_key"
    dim_time_hour ||--o{ vw_rain_vs_train_delay_impact : "time_key"
```

- Trains get their corridor through their station. A second path from trains to `dim_corridor` would be ambiguous, and Power BI refuses it.
- `vw_rain_vs_train_delay_impact` is a flat table for the rain pages. It is stored as a table, because Direct Lake cannot read a database view.

## Key definitions

| Term | Rule |
| :-- | :-- |
| **Capture** | One download of one source. Trains are captured about 20 times a day, hazards about 17 times, weather once a day and the timetable once a week. |
| **Delay** | The latest delay that TfNSW **published** for a train at a stop. It is a prediction or a value kept after the arrival, not a measured arrival. |
| **Late** | The delay is more than 5 minutes (300 seconds). |
| **On-time figures** | They use only rows where `is_in_on_time_rate` is true: the row has a delay, the train carries passengers, and the delay was published at most 15 minutes before the arrival or has no arrival time. |
| **Cancelled stop** | The trip was cancelled in or after the last capture that shows the stop. Decided per stop, because a cancelled trip can return with fewer stops. |
| **Rain of an hour** | The rain that fell during the hour. Open-Meteo labels rain with the end of its hour, so the value comes from the row one hour later. |
| **Rain band** | `NONE` is 0 mm in the hour, `LIGHT` is less than 1 mm, `MODERATE_PLUS` is 1 mm or more. |
| **Weather corridor** | One of four points with weather data. A station belongs to the nearest one, up to 45 km away, if a suburban line T1 to T9 stopped there in the first timetable that lists the station. Other lines in a later timetable do not move a station in or out. A road hazard belongs to the nearest one, up to 45 km away. |
| **Station version** | A new version of a stop starts when its name, first line, corridor or position changes, or when it returns after it was missing (slowly changing dimension type 2). |

The reasons are in [`ADR-002`](ADR/ADR-002-static-gtfs-and-corridor-mapping.md), sections 2.2, 2.3, 2.7 and 2.8.

### Line codes

| Codes | `service_group` | Meaning |
| :-- | :-- | :-- |
| `T1` to `T9` | `SUBURBAN` | Sydney suburban lines |
| `BMT`, `CCN`, `HUN`, `SCO`, `SHL` | `INTERCITY` | Blue Mountains, Central Coast & Newcastle, Hunter, South Coast, Southern Highlands |
| `NRC`, `NRW`, `STH`, `WST` | `INTERCITY` | Regional trains to the North Coast, North West, South and West of NSW. A new code would also be `INTERCITY`. |
| `Non Revenue`, `Out Of Service` | `NON_PASSENGER` | Trains without passengers |

## Gold tables

### `dim_date`

Fixed calendar with Australian financial years, seasons and public holidays for all of NSW ([source](https://www.nsw.gov.au/about-nsw/public-holidays)). A fact outside these days stops the run.

**Key**: `date_key`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `date_key` | long | no | Sydney calendar day as YYYYMMDD. Key. |
| `calendar_date` | date | no | Sydney calendar day. |
| `calendar_year` | long | no | Calendar year. |
| `month_number` | long | no | Month, 1 to 12. Sorts month_name. |
| `month_name` | string | no | Name of the month. |
| `day_of_week_number` | long | no | Day of the week, Monday is 1. Sorts day_name. |
| `day_name` | string | no | Name of the day. |
| `financial_year` | string | no | Australian financial year, July to June, named after the year it ends. FY2027 starts in July 2026. |
| `financial_quarter` | long | no | Quarter of the financial year. July to September is 1. |
| `season` | string | no | Southern Hemisphere season. Summer is December to February. |
| `season_sort` | long | no | Sorts season. |
| `is_weekend` | boolean | no | Saturday or Sunday. |
| `is_nsw_public_holiday` | boolean | no | Public holiday for all of NSW. Local holidays and the Bank Holiday do not count. |
| `public_holiday_name` | string | yes | Name of the public holiday, blank on other days. |
| `is_working_day` | boolean | no | Not a weekend and not an NSW public holiday. |

### `dim_time_hour`

Half hours, because the commute bands change at 09:30 and 16:30. Weather and hazards use the first half hour of their hour: report them by `hour_label`, not by `commute_band`.

**Key**: `time_key`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `time_key` | long | no | Half hour of the Sydney day, from 0 to 47. Key. 0 is 00:00, 47 is 23:30. |
| `hour_of_day` | long | no | Hour of the Sydney day, 0 to 23. |
| `hour_label` | string | no | Hour as text, for an axis. For example `07:00`. |
| `half_hour_label` | string | no | Half hour as text, for an axis. For example `07:30`. |
| `commute_band` | string | no | AM_PEAK is 07:00 to before 09:30, PM_PEAK is 16:30 to before 19:00, OFF_PEAK is the rest. The same on every day of the week. For trains only: weather and hazards are hourly. Use it with `is_working_day` for commuting days. |
| `commute_band_sort` | long | no | Sorts commute_band. |

### `dim_corridor`

One filter for weather, hazards and stations.

**Key**: `corridor_code`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `corridor_code` | string | no | Code of the corridor. Use corridor_name in reports. Key. `SYD_CBD`, `SYD_PARRAMATTA`, `SYD_HORNSBY`, `SYD_CAMPBELLTOWN` or `OUTSIDE_SYD_CORRIDORS`. |
| `corridor_name` | string | no | Name of the corridor. |
| `corridor_sort` | long | no | Sorts corridor_name. |

### `dim_station_scd2`

Stops of the weekly TfNSW timetable (static GTFS) with their weather corridor. It has 377 stations (`stop_id` equals `station_id`) and 836 platforms. Trains join only to platforms. No stop has changed so far, so every row is the first version. `station_id` and `distance_to_corridor_km` do not start a new version: they show the last capture of the version. `is_sydney_trains_tline` is the same in every version of a station.

**Key**: `station_sk`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `station_sk` | string | no | Key of one version of a platform or station. Hash of `stop_id` and `valid_from_utc`. |
| `stop_id` | string | no | GTFS id of the platform or station. |
| `stop_name` | string | yes | Name of the platform or station. |
| `station_id` | string | no | GTFS id of the station. In the row of a station it equals stop_id. |
| `route_line` | string | yes | First line at the platform or station: a suburban line before all others, then by the alphabet. It is not the line of a train: use line_code for that. Empty where no passenger line stops. |
| `corridor_code` | string | no | Code of the corridor. Use corridor_name in reports. All platforms of a station share it. |
| `lat` | double | yes | Latitude of the platform or station. |
| `lon` | double | yes | Longitude of the platform or station. |
| `is_sydney_trains_tline` | boolean | no | A suburban line, T1 to T9, stopped at the station in the first timetable that lists it. All its platforms have the same value, and later timetables do not change it. |
| `distance_to_corridor_km` | double | no | Distance from the station to the nearest corridor centre, in km. |
| `valid_from_utc` | timestamp | no | Start of this version, UTC. Time of the timetable capture that first showed it. |
| `valid_to_utc` | timestamp | yes | End of this version, UTC. Blank for the current version. The end is not included. |
| `is_current` | boolean | no | This is the current version. |

### `fact_weather_hourly`

Modelled weather from Open-Meteo since 2023-12-13. `rain_mm` differs by one hour from the Open-Meteo website, see [key definitions](#key-definitions).

**Key**: `corridor_code`, `event_ts_utc`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `corridor_code` | string | no | Code of the corridor. Use corridor_name in reports. |
| `event_ts_utc` | timestamp | no | Start of the hour that the row describes, UTC. |
| `date_key` | long | no | Sydney calendar day as YYYYMMDD. |
| `time_key` | long | no | Half hour of the Sydney day, from 0 to 47. |
| `temperature_c` | double | yes | Temperature at the start of the hour, in degrees Celsius. |
| `relative_humidity_pct` | double | yes | Relative humidity at the start of the hour, in percent. |
| `wind_speed_kmh` | double | yes | Wind speed at the start of the hour, in km/h. |
| `rain_mm` | double | yes | Rain that fell in this hour, in mm. Open-Meteo labels the same rain one hour later. Empty when that later hour is missing, never 0. |
| `rain_band` | string | yes | NONE is 0 mm in the hour, LIGHT is less than 1 mm, MODERATE_PLUS is 1 mm or more. |
| `rain_band_sort` | long | yes | Sorts rain_band. |
| `is_forecast` | boolean | no | The hour, or its rain, was still a forecast when it was captured. |

### `fact_train_delays`

The last known state of each train at each stop, from TfNSW GTFS-Realtime. Use `is_in_on_time_rate` for every on-time figure: 211,280 of 235,479 rows count.

**Key**: `trip_id`, `service_date`, `stop_id`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `trip_id` | string | no | GTFS id of the trip. It repeats on other days. |
| `service_date` | date | no | Sydney day on which the trip was seen. A trip that is in the feed on both sides of midnight gets two days. Use `date_key` for reports. |
| `stop_id` | string | no | GTFS id of the platform. |
| `station_sk` | string | no | Key of one version of a platform. The version that was valid at the last capture, or the first version for a train seen earlier. |
| `date_key` | long | no | Sydney calendar day as YYYYMMDD. From `event_ts_utc`. |
| `time_key` | long | no | Half hour of the Sydney day, from 0 to 47. From `event_ts_utc`. |
| `event_ts_utc` | timestamp | no | Time of the row, UTC. The first of these that exists: `arrival_time_utc`, `delay_snapshot_ts_utc`, `latest_snapshot_ts_utc`. It decides the day, the half hour and the hour of weather. |
| `route_id` | string | no | GTFS id of the route. |
| `line_code` | string | no | Line of the train, from its own route. For example T1 or CCN. See [line codes](#line-codes). |
| `service_group` | string | no | SUBURBAN is T1 to T9, INTERCITY is the longer lines, NON_PASSENGER carries no passengers. |
| `trip_schedule_relationship` | string | yes | SCHEDULED for normal trips, REPLACEMENT mostly for changed trips during trackwork, ADDED for extra trips. Blank when the feed sends none. |
| `latest_snapshot_ts_utc` | timestamp | no | Last capture that contains this stop, UTC. |
| `delay_snapshot_ts_utc` | timestamp | yes | Capture that the delay comes from, UTC. It can be older than the last capture, because the feed clears the delay of some trains after they have passed. |
| `arrival_time_utc` | timestamp | yes | Published arrival time, UTC. A prediction, or the time kept after the arrival. The feed leaves it out for most regular trains. |
| `prediction_lead_minutes` | double | yes | Minutes from the capture that published the delay to the arrival. Negative when it was published after the arrival. Empty without an arrival time or a delay. |
| `latest_observed_delay_seconds` | long | yes | Latest published delay in seconds. Negative is early. Empty when none was published and for cancelled or skipped stops, never 0 instead. |
| `is_delayed_gt_5min` | boolean | yes | The latest published delay is more than 5 minutes. Blank without a delay. Exactly 5 minutes is not late. |
| `is_stop_skipped` | boolean | no | The train does not stop here. |
| `is_cancelled` | boolean | no | The stop was cancelled. Cancelled stops do not count in the on-time figures. |
| `is_in_on_time_rate` | boolean | no | The row counts in the on-time figures: a passenger train that stops, whose delay was published at most 15 minutes before arrival, or without an arrival time. |
| `snapshot_count` | long | no | Number of captures that contain this stop. |

### `fact_traffic_hazards`

Open road hazards from TfNSW Live Traffic, by hour. Count new hazards with `is_first_hour`, not with the number of rows: a long-running notice has a row for every hour.

**Key**: `hazard_id`, `event_ts_utc`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `hazard_id` | string | no | TfNSW id of the hazard. |
| `event_ts_utc` | timestamp | no | Start of the hour, UTC. The rows of a hazard run from its creation, or from the first capture if that is later, to the last capture that shows it. |
| `date_key` | long | no | Sydney calendar day as YYYYMMDD. |
| `time_key` | long | no | Half hour of the Sydney day, from 0 to 47. |
| `corridor_code` | string | no | Code of the corridor. Use corridor_name in reports. The nearest corridor centre, up to 45 km away. |
| `main_category` | string | yes | Type of hazard, for example CRASH. This, the next five columns and `corridor_code` come from the latest update of the hazard. |
| `road_name` | string | yes | Road of the hazard. |
| `suburb` | string | yes | Suburb of the hazard. |
| `is_major` | boolean | yes | TfNSW marks the hazard as major. |
| `latitude` | double | no | Latitude of the hazard. |
| `longitude` | double | no | Longitude of the hazard. |
| `created_ts_utc` | timestamp | yes | Time at which TfNSW created the hazard, UTC. |
| `last_seen_ts_utc` | timestamp | no | Last capture that contains the hazard, UTC. |
| `is_first_hour` | boolean | no | The hour in which TfNSW created the hazard. A hazard from before the hour of the first capture has no such row. |
| `was_captured` | boolean | no | A hazard capture ran in this hour. It is false mostly at night. Compare hours only where it is true. |

### `vw_rain_vs_train_delay_impact`

Rows of `fact_train_delays` that count in the on-time figures, joined to the weather of their corridor and hour. Rows outside the four corridors, in a forecast hour or without rain data are left out. Trains in the same corridor and hour share one weather value, so the sample size is the number of hours, not the number of rows.

**Key**: `trip_id`, `service_date`, `stop_id`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `trip_id` | string | no | GTFS id of the trip. It repeats on other days. |
| `service_date` | date | no | Sydney day on which the trip was seen. |
| `stop_id` | string | no | GTFS id of the platform. |
| `station_sk` | string | no | Key of one version of a platform. |
| `station_id` | string | no | GTFS id of the station that the platform belongs to. |
| `stop_name` | string | yes | Name of the platform. |
| `date_key` | long | no | Sydney calendar day as YYYYMMDD. |
| `time_key` | long | no | Half hour of the Sydney day, from 0 to 47. |
| `corridor_code` | string | no | Code of the corridor. Use corridor_name in reports. |
| `line_code` | string | no | Line of the train, from its own route. For example T1 or CCN. |
| `service_group` | string | no | SUBURBAN is T1 to T9, INTERCITY is the longer lines. Trains without passengers are not in this table. |
| `trip_schedule_relationship` | string | yes | SCHEDULED for normal trips, REPLACEMENT mostly for changed trips during trackwork, ADDED for extra trips. Blank when the feed sends none. |
| `latest_observed_delay_seconds` | long | no | Latest published delay in seconds. Negative is early. Never empty in this table. |
| `is_delayed_gt_5min` | boolean | no | The latest published delay is more than 5 minutes. Never empty in this table. |
| `prediction_lead_minutes` | double | yes | Minutes from the capture that published the delay to the arrival. Negative when it was published after the arrival. At most 15 in this table. |
| `weather_hour_utc` | timestamp | no | Start of the weather hour, UTC. Count rainy hours with it, not with Sydney hours, because those repeat when daylight saving ends. |
| `temperature_c` | double | yes | Temperature at the start of the hour, in degrees Celsius. |
| `relative_humidity_pct` | double | yes | Relative humidity at the start of the hour, in percent. |
| `wind_speed_kmh` | double | yes | Wind speed at the start of the hour, in km/h. |
| `rain_mm` | double | no | Rain that fell in this hour, in mm. Open-Meteo labels the same rain one hour later. |
| `rain_band` | string | no | NONE is 0 mm in the hour, LIGHT is less than 1 mm, MODERATE_PLUS is 1 mm or more. |
| `rain_band_sort` | long | no | Sorts rain_band. |
| `commute_band` | string | no | AM_PEAK is 07:00 to before 09:30, PM_PEAK is 16:30 to before 19:00, OFF_PEAK is the rest. |
| `commute_band_sort` | long | no | Sorts commute_band. |
| `is_working_day` | boolean | no | Not a weekend and not an NSW public holiday. |

## Silver tables

Cleaned source rows in the time and units of the source. When a key was captured more than once, the latest capture wins.

### `silver_weather_hourly`

Hourly weather from Open-Meteo for the four corridor centres. The daily capture replaces older values of the same hour.

**Key**: `corridor_code`, `event_ts_utc`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `corridor_code` | string | no | Code of the corridor. The weather is taken at its centre. |
| `event_ts_utc` | timestamp | no | Time label of Open-Meteo, UTC. Rain is the sum of the hour **before** it; the other values are for this moment. |
| `event_ts_sydney` | string | no | The same time in Sydney, as ISO 8601 text with the UTC offset. |
| `temperature_2m` | double | yes | Temperature 2 m above ground, in degrees Celsius. |
| `relative_humidity_2m` | double | yes | Relative humidity 2 m above ground, in percent. |
| `precipitation` | double | yes | Rain, showers and snow of the hour before, in mm. |
| `wind_speed_10m` | double | yes | Wind speed 10 m above ground, in km/h. |
| `weather_code` | long | yes | WMO weather code, for example 61 for light rain. Not used in Gold. |
| `api_mode` | string | no | `backfill` for the history (Archive API), `incremental` for the daily capture (Forecast API). |
| `is_forecast` | boolean | no | The time was still in the future when it was captured. |
| `_source_system` | string | no | Name of the source. |
| `_ingestion_ts_utc` | timestamp | no | Time of the capture, UTC. |
| `_batch_id` | string | no | Id of the capture: source, time and 8 random characters. |
| `_raw_payload_hash` | string | no | SHA-256 of the response for this corridor. Weather responses are not archived, because Open-Meteo can be asked again. |

### `silver_train_delays`

Every accepted stop of every train capture, so the change of a delay over time is kept.

**Key**: `trip_id`, `stop_id`, `snapshot_ts_utc`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `trip_id` | string | no | GTFS id of the trip. It repeats on other days. |
| `stop_id` | string | no | GTFS id of the platform. |
| `snapshot_ts_utc` | timestamp | no | Time at which TfNSW made the feed, UTC. |
| `event_ts_sydney` | string | no | `snapshot_ts_utc` in Sydney, as ISO 8601 text with the UTC offset. |
| `service_date` | date | no | Sydney day of `snapshot_ts_utc`. The feed never sends the real service date. |
| `route_id` | string | yes | GTFS id of the route. |
| `trip_schedule_relationship` | string | yes | `SCHEDULED`, `REPLACEMENT`, `ADDED` or `CANCELED`. Empty when the feed sends none. |
| `stop_schedule_relationship` | string | yes | `SCHEDULED` or `SKIPPED` so far. Empty when the feed sends none. |
| `arrival_delay_seconds` | long | yes | Published delay of the arrival. Negative is early. Empty means that none was published, not that the train is on time. |
| `arrival_time_utc` | timestamp | yes | Published arrival time, UTC. |
| `departure_delay_seconds` | long | yes | Published delay of the departure. Never used to fill the arrival delay. |
| `departure_time_utc` | timestamp | yes | Published departure time, UTC. |
| `_source_system` | string | no | Name of the source. |
| `_ingestion_ts_utc` | timestamp | no | Time of the capture, UTC. |
| `_batch_id` | string | no | Id of the capture: source, time and 8 random characters. It is also in the name of the archived response. |
| `_raw_payload_hash` | string | no | SHA-256 of the original response. |

### `silver_traffic_hazards`

Every accepted update of a road hazard in Greater Sydney.

**Key**: `hazard_id`, `last_updated_ts_utc`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `hazard_id` | string | no | TfNSW id of the hazard, as text. |
| `last_updated_ts_utc` | timestamp | no | Time of the last change by TfNSW, UTC. |
| `event_ts_sydney` | string | no | `last_updated_ts_utc` in Sydney, as ISO 8601 text with the UTC offset. |
| `created_ts_utc` | timestamp | yes | Time at which TfNSW created the hazard, UTC. |
| `headline` | string | yes | Headline. Mostly an empty text: use `display_name`. |
| `main_category` | string | yes | Type of hazard, for example `CRASH`. |
| `display_name` | string | yes | Type and short description. |
| `is_major` | boolean | yes | TfNSW marks the hazard as major. |
| `ended` | boolean | yes | TfNSW marks the hazard as ended. Always false so far. |
| `road_name` | string | yes | Road of the hazard. |
| `suburb` | string | yes | Suburb of the hazard. |
| `region` | string | yes | Region of the hazard. |
| `latitude` | double | no | Latitude of the hazard. |
| `longitude` | double | no | Longitude of the hazard. |
| `_source_system` | string | no | Name of the source. |
| `_ingestion_ts_utc` | timestamp | no | Time of the capture, UTC. |
| `_batch_id` | string | no | Id of the capture: source, time and 8 random characters. It is also in the name of the archived response. |
| `_raw_payload_hash` | string | no | SHA-256 of the original response. |

## Quarantine and audit

No row is dropped silently. Every source row is either accepted or kept in `silver_quarantine` with its reason, and `audit_pipeline_runs` counts both for each capture.

### `silver_quarantine`

Rows that failed a check. The same train or hazard can appear in many captures, so rows are not events.

**Key**: `source_table`, `_batch_id`, `bronze_row_number`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `source_table` | string | no | Bronze table of the source. |
| `_batch_id` | string | no | Id of the capture. |
| `bronze_row_number` | long | no | Position of the row in its capture, starting at 1. |
| `rule_failed` | string | no | Check that the row failed. The first rule that matches, see [quarantine rules](#quarantine-rules). |
| `raw_payload_json` | string | no | The full source row as JSON. The Power BI model leaves it out, and the MCP server shows only the length of its texts. |
| `_raw_payload_hash` | string | no | Hash of the original response. SHA-256. |
| `_ingestion_ts_utc` | timestamp | no | Time of the capture, UTC. |
| `quarantined_ts_utc` | timestamp | no | Time of the pipeline run that set the row aside, UTC. |

### `audit_pipeline_runs`

Row counts of each capture, from the latest pipeline run. Captures of the timetable (`raw_tfnsw_static_stops`) are not in it.

**Key**: `source_table`, `_batch_id`

| Column | Type | Empty | Meaning |
| :-- | :-- | :-- | :-- |
| `source_table` | string | no | Bronze table of the source. |
| `_batch_id` | string | no | Id of the capture. |
| `run_id` | string | no | Id of the pipeline run that last processed the capture. |
| `ingestion_status` | string | no | Result of the capture. NO_MANIFEST marks the first captures, made before run records existed. The other values are `SUCCESS`, `EMPTY` and `FAILED`. |
| `bronze_rows` | long | no | Rows in the capture. |
| `rows_offered_to_merge` | long | no | Rows that passed every check. |
| `rows_quarantined` | long | no | Rows that failed a check. `bronze_rows` always equals `rows_offered_to_merge` plus `rows_quarantined`; otherwise the run stops. |
| `processed_ts_utc` | timestamp | no | Time of the pipeline run, UTC. |

### Quarantine rules

Rules are checked in this order, and a row gets the first one that matches. An empty value never breaks a limit. Both ends of a range are allowed.

| Rule | Source | A row fails when | Rows |
| :-- | :-- | :-- | --: |
| `WEATHER_NULL_KEY` | Weather | the corridor or the time is empty | 0 |
| `TEMP_OUT_OF_BOUNDS` | Weather | the temperature is outside -15 to 55 °C | 0 |
| `HUMIDITY_OUT_OF_BOUNDS` | Weather | the humidity is outside 0 to 100% | 0 |
| `NEGATIVE_PRECIPITATION` | Weather | the rain is below 0 mm | 0 |
| `WEATHER_DUPLICATE_IN_BATCH` | Weather | the key repeats within one capture | 0 |
| `TRAIN_NO_STOP_TIME_UPDATE` | Trains | the message is about a whole trip and has no stops, for example a cancellation | 13,821 |
| `PROTOBUF_DECODE_PARTIAL` | Trains | the message is incomplete | 0 |
| `TRAIN_NULL_KEY` | Trains | the trip, stop or capture time is empty | 0 |
| `UNMATCHED_STOP_ID` | Trains | the stop is in no captured timetable | 0 |
| `DELAY_OUT_OF_BOUNDS` | Trains | the arrival delay is outside -1800 to 21600 seconds (30 minutes early to 6 hours late) | 15 |
| `TRAIN_DUPLICATE_IN_BATCH` | Trains | the key repeats within one capture | 0 |
| `HAZARD_NULL_KEY` | Hazards | the id or the time of the last update is empty | 0 |
| `INVALID_SYDNEY_COORDS` | Hazards | the position is empty, or outside latitude -34.5 to -33.3 or longitude 150.3 to 151.6 | 5,000 |
| `HAZARD_DUPLICATE_IN_BATCH` | Hazards | the key repeats within one capture | 0 |

Most quarantined rows are not errors: `INVALID_SYDNEY_COORDS` holds hazards in the rest of NSW, and `TRAIN_NO_STOP_TIME_UPDATE` holds messages about whole trips. Gold reads the cancellations from there.

## Bronze files

Parquet files with the source rows as they were received, on the `data-snapshots` branch. Each capture also has a run record (`_manifests`), and the TfNSW responses are archived as `.gz` files (`_raw_payloads`).

| Table | Source | One row is | Not carried into Silver |
| :-- | :-- | :-- | :-- |
| `raw_open_meteo_hourly` | Open-Meteo Archive and Forecast API | a corridor and hour | `latitude`, `longitude` |
| `raw_tfnsw_train_trip_updates` | TfNSW GTFS-Realtime Trip Updates v2, Sydney Trains | a stop of a trip update | `entity_id`, `feed_timestamp_epoch`, `is_partial_decode`, and `direction_id`, `start_date`, `start_time`, `vehicle_id` and `stop_sequence`, which the feed never fills |
| `raw_tfnsw_traffic_hazards` | TfNSW Live Traffic Hazards | a hazard anywhere in NSW | `raw_properties_json`, only in files before 2026-12-19 |
| `raw_tfnsw_static_stops` | TfNSW Timetables For Realtime, Sydney Trains | a stop of the timetable | no Silver table: it feeds `dim_station_scd2`, the lines of the trains and the check `UNMATCHED_STOP_ID` |

Licences and attribution are in the [README](../README.md#data-sources--licences).

## Power BI measures

All figures in the report use these measures. "(100+)" means that groups with fewer than 100 stop records stay blank, because a few trains would decide their rate. The model also has the tables `audit_pipeline_runs` and `silver_quarantine` (without the raw source rows) and the small table `late_limit`, which holds the limits in minutes for one chart.

### Punctuality

| Measure | Meaning |
| :-- | :-- |
| `Station` | Name of the station without the platform, for a table with one row per station_id. Blank without stop records and in a total. |
| `Stop Records` | Train stops that count in the on-time figures. One train gives one record per stop. |
| `On-Time %` | Share of stop records whose latest published delay is 5 minutes or less. This is not the official TfNSW punctuality figure. |
| `Late %` | Share of stop records whose latest published delay is more than 5 minutes. |
| `Avg Delay (min)` | Mean delay of the stop records in minutes. Early trains count as negative. |
| `Trips` | Train trips with at least one stop record. The same trip on another day counts again. |
| `Days Captured` | Sydney days with at least one stop record. The last day can be incomplete. |
| `Cancelled %` | Share of passenger train stops that were cancelled. The real share is higher: most cancelled trips are published without stops and have no row here. |
| `Data Note` | Period and number of days of the train data, with a warning while there are fewer than 30 days. Filters do not change it. |
| `Late % (100+)` | Late % for groups with at least 100 stop records. Blank for smaller groups, because a few trains would decide their rate. |

<details>
<summary>DAX formulas: Punctuality</summary>

```dax
Station =
    VAR PlatformName = MIN(dim_station_scd2[stop_name])
    RETURN
        IF(
            HASONEVALUE(dim_station_scd2[station_id]) && NOT ISBLANK([Stop Records]),
            LEFT(PlatformName, SEARCH(" Station", PlatformName, 1, LEN(PlatformName) + 1) - 1)
        )

Stop Records = CALCULATE(COUNTROWS(fact_train_delays), KEEPFILTERS(fact_train_delays[is_in_on_time_rate] = TRUE()))

On-Time % = IF(NOT ISBLANK([Late %]), 1 - [Late %])

Late % = DIVIDE(CALCULATE([Stop Records], KEEPFILTERS(fact_train_delays[is_delayed_gt_5min] = TRUE())) + 0, [Stop Records])

Avg Delay (min) = DIVIDE(CALCULATE(AVERAGE(fact_train_delays[latest_observed_delay_seconds]), KEEPFILTERS(fact_train_delays[is_in_on_time_rate] = TRUE())), 60)

Trips = COUNTROWS(CALCULATETABLE(SUMMARIZE(fact_train_delays, fact_train_delays[trip_id], fact_train_delays[service_date]), KEEPFILTERS(fact_train_delays[is_in_on_time_rate] = TRUE())))

Days Captured = CALCULATE(DISTINCTCOUNT(fact_train_delays[date_key]), KEEPFILTERS(fact_train_delays[is_in_on_time_rate] = TRUE()))

Cancelled % = DIVIDE(CALCULATE(COUNTROWS(fact_train_delays), KEEPFILTERS(fact_train_delays[service_group] <> "NON_PASSENGER"), KEEPFILTERS(fact_train_delays[is_cancelled] = TRUE())) + 0, CALCULATE(COUNTROWS(fact_train_delays), KEEPFILTERS(fact_train_delays[service_group] <> "NON_PASSENGER")))

Data Note =
    VAR FirstDay = CALCULATE(MIN(fact_train_delays[date_key]), REMOVEFILTERS(), fact_train_delays[is_in_on_time_rate] = TRUE())
    VAR LastDay = CALCULATE(MAX(fact_train_delays[date_key]), REMOVEFILTERS(), fact_train_delays[is_in_on_time_rate] = TRUE())
    VAR Days = CALCULATE([Days Captured], REMOVEFILTERS())
    VAR FirstText = FORMAT(LOOKUPVALUE(dim_date[calendar_date], dim_date[date_key], FirstDay), "d mmm yyyy", "en-US")
    VAR LastText = FORMAT(LOOKUPVALUE(dim_date[calendar_date], dim_date[date_key], LastDay), "d mmm yyyy", "en-US")
    RETURN
        "Trains from " & FirstText & " to " & LastText & " (" & Days & " days)."
            & IF(Days < 30, " Fewer than 30 days: this checks the pipeline and is not a finding.")

Late % (100+) = IF([Stop Records] >= 100, [Late %])
```

</details>

### Rain and delays

| Measure | Meaning |
| :-- | :-- |
| `Matched Data Note` | Period and number of days of the stop records that are matched to weather, with a warning while there are fewer than 30 days. Filters do not change it. |
| `Matched Stop Records` | Stop records in the four corridors that are matched to an hour of weather that is no longer a forecast. |
| `Matched On-Time %` | On-time share of the matched stop records. It differs from On-Time %, which also covers stops outside the corridors and hours without past weather. |
| `Matched Late %` | Share of matched stop records with a delay of more than 5 minutes. |
| `Matched Avg Delay (min)` | Mean delay of the matched stop records in minutes. Early trains count as negative. |
| `Corridor Hours` | Pairs of corridor and hour behind the figure. All trains in one pair share the same weather. |
| `Clock Hours` | Different hours behind the figure. Corridors with the same rain in the same hour count once, so this is the most careful sample size. |
| `Weather Days` | Different Sydney days behind the figure. |
| `Rain Note` | Stop records, hours and days behind the highest rain band, for the current filters. A selected rain band does not change it. |
| `Matched Late % (100+)` | Matched Late % for groups with at least 100 stop records. Blank for smaller groups. |
| `Wind Note` | Why the report has no wind figures yet. Filters do not change it. |

<details>
<summary>DAX formulas: Rain and delays</summary>

```dax
Matched Data Note =
    VAR FirstDay = CALCULATE(MIN(vw_rain_vs_train_delay_impact[date_key]), REMOVEFILTERS())
    VAR LastDay = CALCULATE(MAX(vw_rain_vs_train_delay_impact[date_key]), REMOVEFILTERS())
    VAR Days = CALCULATE([Weather Days], REMOVEFILTERS())
    VAR FirstText = FORMAT(LOOKUPVALUE(dim_date[calendar_date], dim_date[date_key], FirstDay), "d mmm yyyy", "en-US")
    VAR LastText = FORMAT(LOOKUPVALUE(dim_date[calendar_date], dim_date[date_key], LastDay), "d mmm yyyy", "en-US")
    RETURN
        "Trains matched to past weather from " & FirstText & " to " & LastText & " (" & Days & " days). Hours that were still a forecast are left out."
            & IF(Days < 30, " Fewer than 30 days: this checks the pipeline and is not a finding.")

Matched Stop Records = COUNTROWS(vw_rain_vs_train_delay_impact)

Matched On-Time % = IF(NOT ISBLANK([Matched Late %]), 1 - [Matched Late %])

Matched Late % = DIVIDE(CALCULATE(COUNTROWS(vw_rain_vs_train_delay_impact), KEEPFILTERS(vw_rain_vs_train_delay_impact[is_delayed_gt_5min] = TRUE())) + 0, [Matched Stop Records])

Matched Avg Delay (min) = DIVIDE(AVERAGE(vw_rain_vs_train_delay_impact[latest_observed_delay_seconds]), 60)

Corridor Hours = COUNTROWS(SUMMARIZE(vw_rain_vs_train_delay_impact, vw_rain_vs_train_delay_impact[corridor_code], vw_rain_vs_train_delay_impact[weather_hour_utc]))

Clock Hours = DISTINCTCOUNT(vw_rain_vs_train_delay_impact[weather_hour_utc])

Weather Days = DISTINCTCOUNT(vw_rain_vs_train_delay_impact[date_key])

Rain Note =
    "Rain of 1 mm or more: " & FORMAT(CALCULATE([Matched Stop Records], vw_rain_vs_train_delay_impact[rain_band] = "MODERATE_PLUS") + 0, "#,0")
        & " stop records. Clock hours: " & CALCULATE([Clock Hours], vw_rain_vs_train_delay_impact[rain_band] = "MODERATE_PLUS") + 0
        & ". Days: " & CALCULATE([Weather Days], vw_rain_vs_train_delay_impact[rain_band] = "MODERATE_PLUS") + 0 & "."

Matched Late % (100+) = IF([Matched Stop Records] >= 100, [Matched Late %])

Wind Note =
    VAR Windy = CALCULATE([Corridor Hours], REMOVEFILTERS(), vw_rain_vs_train_delay_impact[wind_speed_kmh] >= 30) + 0
    VAR AllHours = CALCULATE([Corridor Hours], REMOVEFILTERS())
    VAR Days = CALCULATE([Weather Days], REMOVEFILTERS())
    RETURN
        "Wind is not in this report yet: " & Windy & " of " & AllHours & " corridor hours had wind of 30 km/h or more."
            & IF(Days < 30, " The decision follows when there are 30 days of data.")
```

</details>

### Rain trend

| Measure | Meaning |
| :-- | :-- |
| `Rain by Hour (mm)` | Mean rain of the selected corridors, for the latest six days with trains in the selection. Blank for other days and for forecast hours. |
| `Matched On-Time % (100+)` | Matched On-Time % for groups with at least 100 stop records. Blank for smaller groups. |
| `On-Time % by Hour` | Matched On-Time % (100+) for the latest six days in the selection. Blank for other days, so that the days fit side by side. |
| `Later Than Limit %` | Share of matched stop records with a delay above the limit from the late_limit table. At 5 minutes it equals Matched Late %. |

<details>
<summary>DAX formulas: Rain trend</summary>

```dax
Rain by Hour (mm) =
    VAR SelectedDays = CALCULATETABLE(VALUES(vw_rain_vs_train_delay_impact[date_key]), ALLSELECTED())
    VAR LatestDays = TOPN(6, SelectedDays, vw_rain_vs_train_delay_impact[date_key], DESC)
    RETURN
        IF(SELECTEDVALUE(dim_date[date_key]) IN LatestDays, CALCULATE(AVERAGE(fact_weather_hourly[rain_mm]), KEEPFILTERS(fact_weather_hourly[is_forecast] = FALSE())))

Matched On-Time % (100+) = IF([Matched Stop Records] >= 100, [Matched On-Time %])

On-Time % by Hour =
    VAR SelectedDays = CALCULATETABLE(VALUES(vw_rain_vs_train_delay_impact[date_key]), ALLSELECTED())
    VAR LatestDays = TOPN(6, SelectedDays, vw_rain_vs_train_delay_impact[date_key], DESC)
    RETURN
        IF(SELECTEDVALUE(dim_date[date_key]) IN LatestDays, [Matched On-Time % (100+)])

Later Than Limit % =
    VAR LimitMinutes = SELECTEDVALUE(late_limit[minutes])
    RETURN
        IF(
            NOT ISBLANK(LimitMinutes),
            DIVIDE(CALCULATE(COUNTROWS(vw_rain_vs_train_delay_impact), KEEPFILTERS(vw_rain_vs_train_delay_impact[latest_observed_delay_seconds] > LimitMinutes * 60)) + 0, [Matched Stop Records])
        )
```

</details>

### Road hazards

| Measure | Meaning |
| :-- | :-- |
| `New Incidents` | Hazards counted once, in the hour in which they began. Hazards that began before the hour of the first capture are left out. |
| `New Incidents Captured` | New incidents in hours with a capture and rain data (no forecast). ADVERSE WEATHER is left out, because it already means bad weather. |
| `Incidents per 100 Corridor Hours` | New Incidents Captured for every 100 Corridor Hours Captured, so that a rare rain band can be compared with a common one. Blank when only ADVERSE WEATHER is selected. |
| `Hazard Note` | Period of the hazard data and the number of hours with a capture. Filters do not change it. |
| `Corridor Hours Captured` | Pairs of corridor and hour with rain data (no forecast) in which a hazard capture ran. The basis for a fair comparison of incidents. |
| `Clock Hours Captured` | Different hours behind Corridor Hours Captured. This is the most careful sample size. |

<details>
<summary>DAX formulas: Road hazards</summary>

```dax
New Incidents = CALCULATE(COUNTROWS(fact_traffic_hazards), KEEPFILTERS(fact_traffic_hazards[is_first_hour] = TRUE()))

New Incidents Captured =
    VAR RainHours = CALCULATETABLE(SUMMARIZE(fact_weather_hourly, fact_weather_hourly[corridor_code], fact_weather_hourly[event_ts_utc]), KEEPFILTERS(fact_weather_hourly[is_forecast] = FALSE()), KEEPFILTERS(NOT ISBLANK(fact_weather_hourly[rain_band])))
    RETURN
        CALCULATE(
            [New Incidents],
            KEEPFILTERS(fact_traffic_hazards[was_captured] = TRUE()),
            KEEPFILTERS(fact_traffic_hazards[main_category] <> "ADVERSE WEATHER"),
            KEEPFILTERS(TREATAS(RainHours, fact_traffic_hazards[corridor_code], fact_traffic_hazards[event_ts_utc]))
        )

Incidents per 100 Corridor Hours =
    VAR CountedTypes = EXCEPT(VALUES(fact_traffic_hazards[main_category]), {"ADVERSE WEATHER"})
    RETURN
        IF(
            NOT ISEMPTY(CountedTypes) && NOT ISBLANK([Corridor Hours Captured]),
            DIVIDE([New Incidents Captured] + 0, [Corridor Hours Captured]) * 100
        )

Hazard Note =
    VAR FirstText = FORMAT(CALCULATE(MIN(dim_date[calendar_date]), REMOVEFILTERS(), fact_traffic_hazards), "d mmm yyyy", "en-US")
    VAR LastText = FORMAT(CALCULATE(MAX(dim_date[calendar_date]), REMOVEFILTERS(), fact_traffic_hazards), "d mmm yyyy", "en-US")
    VAR Days = CALCULATE(DISTINCTCOUNT(fact_traffic_hazards[date_key]), REMOVEFILTERS())
    VAR AllHours = CALCULATE(DISTINCTCOUNT(fact_traffic_hazards[event_ts_utc]), REMOVEFILTERS())
    VAR CapturedHours = CALCULATE(DISTINCTCOUNT(fact_traffic_hazards[event_ts_utc]), REMOVEFILTERS(), fact_traffic_hazards[was_captured] = TRUE())
    RETURN
        "Hazards from " & FirstText & " to " & LastText & " (" & Days & " days). A capture ran in " & CapturedHours & " of " & AllHours & " hours."
            & IF(Days < 30, " Fewer than 30 days: this checks the pipeline and is not a finding.")

Corridor Hours Captured =
    VAR CapturedHours =
        CALCULATETABLE(
            VALUES(fact_traffic_hazards[event_ts_utc]),
            REMOVEFILTERS(dim_corridor),
            REMOVEFILTERS(fact_traffic_hazards[main_category]),
            fact_traffic_hazards[was_captured] = TRUE()
        )
    RETURN
        CALCULATE(
            COUNTROWS(fact_weather_hourly),
            KEEPFILTERS(fact_weather_hourly[is_forecast] = FALSE()), KEEPFILTERS(NOT ISBLANK(fact_weather_hourly[rain_band])),
            KEEPFILTERS(TREATAS(CapturedHours, fact_weather_hourly[event_ts_utc]))
        )

Clock Hours Captured =
    VAR CapturedHours =
        CALCULATETABLE(
            VALUES(fact_traffic_hazards[event_ts_utc]),
            REMOVEFILTERS(dim_corridor),
            REMOVEFILTERS(fact_traffic_hazards[main_category]),
            fact_traffic_hazards[was_captured] = TRUE()
        )
    RETURN
        CALCULATE(
            DISTINCTCOUNT(fact_weather_hourly[event_ts_utc]),
            KEEPFILTERS(fact_weather_hourly[is_forecast] = FALSE()), KEEPFILTERS(NOT ISBLANK(fact_weather_hourly[rain_band])),
            KEEPFILTERS(TREATAS(CapturedHours, fact_weather_hourly[event_ts_utc]))
        )
```

</details>

### Data quality

| Measure | Meaning |
| :-- | :-- |
| `Captures` | Captures that the pipeline has processed. |
| `Failed or Empty Captures` | Captures that failed or returned no rows. |
| `Source Rows` | Rows in all captures. The same train or hazard appears in many captures. |
| `Accepted Rows` | Rows that passed every check. |
| `Set Aside %` | Share of source rows that failed a check and are kept apart. |
| `Unexplained Rows` | Source rows that are neither accepted nor set aside. It must be 0: no row is lost without a record. A filter on one failed check does not change it. |
| `Set Aside Rows` | Rows that failed a check, counted in the stored quarantine table. |

<details>
<summary>DAX formulas: Data quality</summary>

```dax
Captures = COUNTROWS(audit_pipeline_runs)

Failed or Empty Captures = CALCULATE(COUNTROWS(audit_pipeline_runs), KEEPFILTERS(audit_pipeline_runs[ingestion_status] IN {"FAILED", "EMPTY"})) + 0

Source Rows = SUM(audit_pipeline_runs[bronze_rows])

Accepted Rows = SUM(audit_pipeline_runs[rows_offered_to_merge])

Set Aside % = DIVIDE([Set Aside Rows] + 0, [Source Rows])

Unexplained Rows = [Source Rows] - [Accepted Rows] - CALCULATE([Set Aside Rows], REMOVEFILTERS(silver_quarantine[rule_failed]))

Set Aside Rows = COUNTROWS(silver_quarantine)
```

</details>

## Known limits

Read these before you quote a figure.

**Trains**

- **Few days**: trains cover 2026-12-19 to the morning of 2026-12-26, a holiday week, and seven of these days are matched to weather. There is no conclusion about rain and delays before about 30 days of data.
- **Not an official figure**: delays are the latest published values and not measured arrivals. Do not compare them with the punctuality that TfNSW reports.
- **The hour can be wrong**: 201,862 of the 211,280 rows in the on-time figures (96%) have no arrival time. Their hour of weather is the hour of the capture.
- **Too few cancellations**: 271 passenger trips were cancelled and did not return in full that day. 181 of them (67%) have no row in `fact_train_delays`, because the feed never showed their stops on that day. `Cancelled %` is therefore too low, and by a different amount for each line, so do not compare lines with it.
- **Trips on two days**: the feed never sends the service date. A trip that is published before midnight for the next day, or stays in the feed after midnight, gets two service days. Among the stops with an arrival time, 457 appear twice, and 13 of them count twice in the on-time figures. Without an arrival time a repeat cannot be recognised.
- **Old values**: 970 of the 211,280 rows have a delay that was published more than an hour after the arrival.

**Weather**

- **A model, not a rain gauge**: Open-Meteo gives one modelled value for each corridor centre, about 33 km away from the farthest station.
- **Two products**: the history comes from the Archive API and the last days from the Forecast API. Nobody has checked yet whether they give the same rain for the same hour.

**Road hazards**

- **Long-running notices**: nine hazards of the type `CHANGED TRAFFIC CONDITIONS`, for example clearways during trackwork, have a row in every hour and make up 71% of all rows.
- **Hours without a capture**: no capture ran in 59 of 174 hours, mostly at night. A hazard that begins and ends between two captures is missed.
- **Ids that end in 0**: 22 of 250 hazards have an id such as `298610.0`, exactly as TfNSW sends it. The same hazard always has the same id.

**Not tested with real data**: a change of a station, a stop that is itself marked as cancelled, and a failed or empty capture. None has happened yet, so only tests with made-up data cover them.
