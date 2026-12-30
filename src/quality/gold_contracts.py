"""Data contract for the Gold layer: keys, columns, limits and the holiday list.

Declarations only, like `contracts.py`, which stays the source of truth for Silver,
corridors and station history. The rules behind the columns are in ADR-002
sections 2.2, 2.3 and 2.7. The dbt models get these values from
`src/transform/gold_delta_writer.py`, so they are written down only once.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from pathlib import Path
from typing import Protocol

from src.quality.contracts import OUTSIDE_CORRIDOR_CODE, TIMESTAMP_TYPE, Column

DIM_DATE = "dim_date"
DIM_TIME_HOUR = "dim_time_hour"
DIM_CORRIDOR = "dim_corridor"
DIM_STATION = "dim_station_scd2"
FACT_WEATHER = "fact_weather_hourly"
FACT_TRAINS = "fact_train_delays"
FACT_HAZARDS = "fact_traffic_hazards"
# Stored as a Delta table: Power BI Direct Lake cannot read a database view.
VIEW_RAIN_DELAY = "vw_rain_vs_train_delay_impact"

# Australian financial years FY2024 to FY2027. A fact outside stops the run.
FIRST_DATE = date(2023, 7, 1)
LAST_DATE = date(2027, 6, 30)

# A train is late when its delay is greater than this, not equal to it.
LATE_AFTER_SECONDS = 300
# A prediction made longer before arrival does not count in an on-time figure.
MAX_PREDICTION_LEAD_MINUTES = 15
# rain_band: NONE is 0 mm, LIGHT is below this value, MODERATE_PLUS from it on.
MODERATE_RAIN_MM = 1.0
EARTH_RADIUS_KM = 6371.0088


# Names for reports, in display order.
CORRIDOR_NAMES = {
    "SYD_CBD": "Sydney CBD",
    "SYD_PARRAMATTA": "Parramatta",
    "SYD_HORNSBY": "Hornsby",
    "SYD_CAMPBELLTOWN": "Campbelltown",
    OUTSIDE_CORRIDOR_CODE: "Outside the corridors",
}


@dataclass(frozen=True)
class CommuteBand:
    """A peak period. Time keys count the half hours of the day from 0."""

    name: str
    first_time_key: int
    last_time_key: int


COMMUTE_BANDS = (
    CommuteBand("AM_PEAK", 14, 18),  # 07:00 to before 09:30
    CommuteBand("PM_PEAK", 33, 37),  # 16:30 to before 19:00
)
OFF_PEAK = "OFF_PEAK"

# ---------------------------------------------------------------------------
# Public holidays for all of NSW
# ---------------------------------------------------------------------------

# Read on 2026-12-24 and 2026-12-25 from https://www.nsw.gov.au/about-nsw/public-holidays
# (2026 and 2027) and its two PDF guides (2021-2023 and 2024-2026). The additional
# day on 2026-04-27 is on the page but not in the older PDF. Local holidays and the
# Bank Holiday are left out: they are not public holidays for the whole state.
NSW_PUBLIC_HOLIDAYS: dict[date, str] = {
    date(2023, 10, 2): "Labour Day",
    date(2023, 12, 25): "Christmas Day",
    date(2023, 12, 26): "Boxing Day",
    date(2024, 1, 1): "New Year's Day",
    date(2024, 1, 26): "Australia Day",
    date(2024, 3, 29): "Good Friday",
    date(2024, 3, 30): "Easter Saturday",
    date(2024, 3, 31): "Easter Sunday",
    date(2024, 4, 1): "Easter Monday",
    date(2024, 4, 25): "Anzac Day",
    date(2024, 6, 10): "King's Birthday",
    date(2024, 10, 7): "Labour Day",
    date(2024, 12, 25): "Christmas Day",
    date(2024, 12, 26): "Boxing Day",
    date(2025, 1, 1): "New Year's Day",
    date(2025, 1, 27): "Australia Day",
    date(2025, 4, 18): "Good Friday",
    date(2025, 4, 19): "Easter Saturday",
    date(2025, 4, 20): "Easter Sunday",
    date(2025, 4, 21): "Easter Monday",
    date(2025, 4, 25): "Anzac Day",
    date(2025, 6, 9): "King's Birthday",
    date(2025, 10, 6): "Labour Day",
    date(2025, 12, 25): "Christmas Day",
    date(2025, 12, 26): "Boxing Day",
    date(2026, 1, 1): "New Year's Day",
    date(2026, 1, 26): "Australia Day",
    date(2026, 4, 3): "Good Friday",
    date(2026, 4, 4): "Easter Saturday",
    date(2026, 4, 5): "Easter Sunday",
    date(2026, 4, 6): "Easter Monday",
    date(2026, 4, 25): "Anzac Day",
    date(2026, 4, 27): "Anzac Day (additional day)",
    date(2026, 6, 8): "King's Birthday",
    date(2026, 10, 5): "Labour Day",
    date(2026, 12, 25): "Christmas Day",
    date(2026, 12, 26): "Boxing Day",
    date(2026, 12, 28): "Boxing Day (additional day)",
    date(2027, 1, 1): "New Year's Day",
    date(2027, 1, 26): "Australia Day",
    date(2027, 3, 26): "Good Friday",
    date(2027, 3, 27): "Easter Saturday",
    date(2027, 3, 28): "Easter Sunday",
    date(2027, 3, 29): "Easter Monday",
    date(2027, 4, 25): "Anzac Day",
    date(2027, 4, 26): "Anzac Day (additional day)",
    date(2027, 6, 14): "King's Birthday",
}

# ---------------------------------------------------------------------------
# Tables
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class GoldTable:
    """One Gold table. `key` identifies a row and is the MERGE key."""

    name: str
    key: tuple[str, ...]
    columns: tuple[Column, ...]


def _required(name: str, sql_type: str) -> Column:
    return Column(name, sql_type, nullable=False)


# Sydney calendar day (YYYYMMDD) and half hour (0-47) of a row's event_ts_utc.
_DATE_AND_TIME = (_required("date_key", "BIGINT"), _required("time_key", "BIGINT"))

# A `*_sort` column orders the text column before it, because Power BI sorts text by
# the alphabet and Direct Lake tables cannot have calculated columns.
DIM_DATE_COLUMNS = (
    _required("date_key", "BIGINT"),
    _required("calendar_date", "DATE"),
    _required("calendar_year", "BIGINT"),
    _required("month_number", "BIGINT"),
    _required("month_name", "VARCHAR"),
    _required("day_of_week_number", "BIGINT"),  # Monday is 1
    _required("day_name", "VARCHAR"),
    _required("financial_year", "VARCHAR"),  # named after the year it ends
    _required("financial_quarter", "BIGINT"),  # July to September is 1
    _required("season", "VARCHAR"),
    _required("season_sort", "BIGINT"),
    _required("is_weekend", "BOOLEAN"),
    _required("is_nsw_public_holiday", "BOOLEAN"),
    Column("public_holiday_name", "VARCHAR"),
    _required("is_working_day", "BOOLEAN"),
)

# Weather and hazards use the first half hour of their hour, so report them by
# hour_label. By commute_band, 09:00 would count as a full peak hour.
DIM_TIME_HOUR_COLUMNS = (
    _required("time_key", "BIGINT"),
    _required("hour_of_day", "BIGINT"),
    _required("hour_label", "VARCHAR"),
    _required("half_hour_label", "VARCHAR"),
    _required("commute_band", "VARCHAR"),
    _required("commute_band_sort", "BIGINT"),
)

# One row per corridor, so that one filter reaches weather, hazards and stations.
# Trains and the view get it through their station; a second path is ambiguous.
DIM_CORRIDOR_COLUMNS = (
    _required("corridor_code", "VARCHAR"),
    _required("corridor_name", "VARCHAR"),
    _required("corridor_sort", "BIGINT"),
)

# station_id and distance_to_corridor_km are not in STATION_TRACKED_COLUMNS. They
# show the last capture of the version. is_sydney_trains_tline is decided by the
# first capture of the station and never changes.
DIM_STATION_COLUMNS = (
    _required("station_sk", "VARCHAR"),
    _required("stop_id", "VARCHAR"),
    Column("stop_name", "VARCHAR"),
    _required("station_id", "VARCHAR"),
    # First line at the platform, never the line of a train.
    Column("route_line", "VARCHAR"),
    _required("corridor_code", "VARCHAR"),
    Column("lat", "DOUBLE"),
    Column("lon", "DOUBLE"),
    _required("is_sydney_trains_tline", "BOOLEAN"),
    _required("distance_to_corridor_km", "DOUBLE"),
    _required("valid_from_utc", TIMESTAMP_TYPE),
    Column("valid_to_utc", TIMESTAMP_TYPE),
    _required("is_current", "BOOLEAN"),
)

FACT_WEATHER_COLUMNS = (
    _required("corridor_code", "VARCHAR"),
    # Start of the hour that the row describes.
    _required("event_ts_utc", TIMESTAMP_TYPE),
    *_DATE_AND_TIME,
    Column("temperature_c", "DOUBLE"),
    Column("relative_humidity_pct", "DOUBLE"),
    Column("wind_speed_kmh", "DOUBLE"),
    # Rain that fell in this hour. Open-Meteo labels it one hour later.
    Column("rain_mm", "DOUBLE"),
    Column("rain_band", "VARCHAR"),
    Column("rain_band_sort", "BIGINT"),
    _required("is_forecast", "BOOLEAN"),
)

FACT_TRAIN_COLUMNS = (
    _required("trip_id", "VARCHAR"),
    _required("service_date", "DATE"),
    _required("stop_id", "VARCHAR"),
    _required("station_sk", "VARCHAR"),
    *_DATE_AND_TIME,
    _required("event_ts_utc", TIMESTAMP_TYPE),
    _required("route_id", "VARCHAR"),
    _required("line_code", "VARCHAR"),
    _required("service_group", "VARCHAR"),
    Column("trip_schedule_relationship", "VARCHAR"),
    _required("latest_snapshot_ts_utc", TIMESTAMP_TYPE),
    Column("delay_snapshot_ts_utc", TIMESTAMP_TYPE),
    Column("arrival_time_utc", TIMESTAMP_TYPE),
    Column("prediction_lead_minutes", "DOUBLE"),
    Column("latest_observed_delay_seconds", "BIGINT"),
    # NULL without a delay, never false.
    Column("is_delayed_gt_5min", "BOOLEAN"),
    _required("is_stop_skipped", "BOOLEAN"),
    _required("is_cancelled", "BOOLEAN"),
    # Every on-time figure uses only rows where this is true.
    _required("is_in_on_time_rate", "BOOLEAN"),
    _required("snapshot_count", "BIGINT"),
)

FACT_HAZARD_COLUMNS = (
    _required("hazard_id", "VARCHAR"),
    _required("event_ts_utc", TIMESTAMP_TYPE),
    *_DATE_AND_TIME,
    _required("corridor_code", "VARCHAR"),
    Column("main_category", "VARCHAR"),
    Column("road_name", "VARCHAR"),
    Column("suburb", "VARCHAR"),
    Column("is_major", "BOOLEAN"),
    _required("latitude", "DOUBLE"),
    _required("longitude", "DOUBLE"),
    Column("created_ts_utc", TIMESTAMP_TYPE),
    _required("last_seen_ts_utc", TIMESTAMP_TYPE),
    _required("is_first_hour", "BOOLEAN"),
    # False when no hazards capture ran in this hour, mostly at night.
    _required("was_captured", "BOOLEAN"),
)

VIEW_RAIN_DELAY_COLUMNS = (
    _required("trip_id", "VARCHAR"),
    _required("service_date", "DATE"),
    _required("stop_id", "VARCHAR"),
    _required("station_sk", "VARCHAR"),
    _required("station_id", "VARCHAR"),
    Column("stop_name", "VARCHAR"),
    *_DATE_AND_TIME,
    _required("corridor_code", "VARCHAR"),
    _required("line_code", "VARCHAR"),
    _required("service_group", "VARCHAR"),
    Column("trip_schedule_relationship", "VARCHAR"),
    _required("latest_observed_delay_seconds", "BIGINT"),
    _required("is_delayed_gt_5min", "BOOLEAN"),
    Column("prediction_lead_minutes", "DOUBLE"),
    # event_ts_utc of the weather row. Count rainy hours by corridor and this column:
    # local hours repeat when daylight saving ends.
    _required("weather_hour_utc", TIMESTAMP_TYPE),
    Column("temperature_c", "DOUBLE"),
    Column("relative_humidity_pct", "DOUBLE"),
    Column("wind_speed_kmh", "DOUBLE"),
    _required("rain_mm", "DOUBLE"),
    _required("rain_band", "VARCHAR"),
    _required("rain_band_sort", "BIGINT"),
    _required("commute_band", "VARCHAR"),
    _required("commute_band_sort", "BIGINT"),
    _required("is_working_day", "BOOLEAN"),
)

_TRAIN_KEY = ("trip_id", "service_date", "stop_id")

# In write order: dimensions first, so that a fact never points to a missing row.
GOLD_TABLES = (
    GoldTable(DIM_DATE, ("date_key",), DIM_DATE_COLUMNS),
    GoldTable(DIM_TIME_HOUR, ("time_key",), DIM_TIME_HOUR_COLUMNS),
    GoldTable(DIM_CORRIDOR, ("corridor_code",), DIM_CORRIDOR_COLUMNS),
    GoldTable(DIM_STATION, ("station_sk",), DIM_STATION_COLUMNS),
    GoldTable(FACT_WEATHER, ("corridor_code", "event_ts_utc"), FACT_WEATHER_COLUMNS),
    GoldTable(FACT_TRAINS, _TRAIN_KEY, FACT_TRAIN_COLUMNS),
    GoldTable(FACT_HAZARDS, ("hazard_id", "event_ts_utc"), FACT_HAZARD_COLUMNS),
    GoldTable(VIEW_RAIN_DELAY, _TRAIN_KEY, VIEW_RAIN_DELAY_COLUMNS),
)

# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------


class BuildGold(Protocol):
    """Signature of `src.transform.gold_delta_writer.build_gold`."""

    def __call__(self, bronze_root: Path, lakehouse_root: Path) -> dict[str, int]:
        """Build every table in GOLD_TABLES and return its number of rows.

        Reads the stored Silver Delta tables under `lakehouse_root` and never
        writes to them. Station stops and route names come from `bronze_root`,
        which must hold every static GTFS capture with its archived payload.

        The full result is calculated on every run, so running again on the same
        input leaves the same rows in every table.

        Raises ValueError when the input is missing, incomplete or inconsistent, for
        example a static GTFS capture in which every route_lines is NULL,
        and RuntimeError when a dbt test fails. Both happen before any write.
        Also raises RuntimeError when a stored table is not as calculated, or when its
        columns differ from the contract.
        """
        ...
