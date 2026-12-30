"""Gold rules on small synthetic Bronze files (ADR-002 sections 2.2, 2.3 and 2.7).

One Bronze root holds every scenario of a topic, because each build starts dbt.
Trip, stop and hazard names say which case they are.
"""

from __future__ import annotations

import hashlib
import shutil
from collections import Counter
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("deltalake")
pytest.importorskip("dbt.version")

from src.quality import contracts as c
from src.quality import gold_contracts as g
from tests import gold_support as gs
from tests import silver_support as s
from tests.gold_independent_check import differences

pytestmark = pytest.mark.transform

OUTSIDE = c.OUTSIDE_CORRIDOR_CODE
HOUR = timedelta(hours=1)
KM_PER_DEGREE = 111.19508  # of latitude, on a sphere of 6371.0088 km


def at(time: str) -> datetime:
    """A Sydney time on Tuesday 2026-12-22, as UTC."""
    return gs.sydney(f"2026-12-22T{time}")


def south_of_campbelltown(km: float) -> dict[str, float]:
    return {"latitude": -34.0650 - km / KM_PER_DEGREE, "longitude": 150.8142}


# --- Weather, trains and hazards ---------------------------------------------

STOPS = [
    {"stop_id": "CBD", "route_lines": "T1,T9"},
    {"stop_id": "PAR", "latitude": -33.8151, "longitude": 151.0011},
    {
        "stop_id": "GOSFORD",
        "latitude": -33.4235,
        "longitude": 151.3411,
        "route_lines": "CCN",
    },
    {"stop_id": "KM_44_9", **south_of_campbelltown(44.9)},
    {"stop_id": "KM_45_1", **south_of_campbelltown(45.1)},
    # No row for the parent station GROUP: its position is the average.
    {
        "stop_id": "GROUP_1",
        "parent_station": "GROUP",
        "latitude": -33.87,
        "longitude": 151.21,
        "route_lines": "CCN,T3",
    },
    {
        "stop_id": "GROUP_2",
        "parent_station": "GROUP",
        "latitude": -33.80,
        "longitude": 151.10,
        "route_lines": "Out Of Service,SCO,BMT",
    },
    # Half a position is no position: the platform decides.
    {"stop_id": "HALF", "latitude": -34.9, "longitude": None},
    {"stop_id": "HALF_1", "parent_station": "HALF"},
    {"stop_id": "DEPOT", "route_lines": "Non Revenue"},
    {"stop_id": None},
]

# Rain by Open-Meteo label on 22 December. The other labels have 0 mm.
RAIN_BY_LABEL = {
    at("00:00"): 1.0,
    at("08:00"): 2.0,
    at("10:00"): 0.1,
    at("11:00"): 0.99,
    at("12:00"): 1.0,
    at("13:00"): None,
    at("16:00"): 5.0,
}
MISSING_LABEL = at("15:00")
WEATHER_CAPTURE = at("23:55")


def _weather_rows() -> list[dict[str, Any]]:
    first = gs.sydney("2026-12-21T22:00")
    hours = [first + i * HOUR for i in range(30)]
    rows = [
        s.weather_row(
            hour,
            temperature_2m=float(i),
            wind_speed_10m=100.0 + i,
            precipitation=RAIN_BY_LABEL.get(hour, 0.0),
        )
        for i, hour in enumerate(hours)
        if hour != MISSING_LABEL
    ]
    # Parramatta has no value after the label 07:00.
    rows += [
        s.weather_row(at(time), corridor_code="SYD_PARRAMATTA", precipitation=0.0)
        for time in ("06:00", "07:00")
    ]
    # The days on which daylight saving ends and starts, from midnight in UTC+11
    # and UTC+10. Rain falls in the second pass through 02:00 in April.
    for start, count in (("2026-04-04T13:00", 26), ("2026-10-03T14:00", 24)):
        for i in range(count):
            hour = s.utc(start) + i * HOUR
            wet = hour == s.utc("2026-04-04T17:00")
            rows.append(s.weather_row(hour, precipitation=3.0 if wet else 0.0))
    return rows


def seen(trip: str, arrival: datetime, **changes: Any) -> dict[str, Any]:
    """A stop update 10 minutes before the arrival."""
    return gs.train(trip, arrival - timedelta(minutes=10), stop_id="CBD") | {
        "arrival_time_utc": arrival,
        **changes,
    }


def update(trip: str, time: str, arrival: str | None, **changes: Any) -> dict:
    """A stop update at `time` with an arrival time, both on 22 December."""
    return gs.train(trip, at(time), stop_id="CBD") | {
        "arrival_time_utc": at(arrival) if arrival else None,
        **changes,
    }


def _train_rows() -> list[dict[str, Any]]:
    no_delay = {"arrival_delay_seconds": None}
    cancel = gs.trip_message
    yesterday = gs.sydney("2026-12-21T20:00")
    rows = [seen(f"rain_{t}", at(t)) for t in RAIN_TRAINS]
    rows += [seen(f"band_{t}", at(t)) for t in BAND_TRAINS]
    rows += [
        seen(f"delay_{delay}", at("09:10"), arrival_delay_seconds=delay)
        for delay in (300, 301, 0, -60, None)
    ]
    rows += [
        seen(f"line_{route}", at("09:10"), route_id=route, arrival_delay_seconds=301)
        for route in gs.ROUTES
    ]
    rows += [
        seen(f"stop_{stop['stop_id']}", at("07:30"), stop_id=stop["stop_id"])
        for stop in STOPS
        if stop["stop_id"]
    ]
    rows += [
        # Cancellations
        update("cancelled", "08:00", "08:10"),
        cancel("cancelled", at("08:30"), "CANCELED"),
        cancel("reinstated", at("08:30"), "CANCELED"),
        update("reinstated", "09:00", "09:10"),
        *(update("shortened", "08:00", "08:10", stop_id=x) for x in ("CBD", "PAR")),
        cancel("shortened", at("08:30"), "CANCELED"),
        update("shortened", "09:00", "09:10", **no_delay),
        update("in_stop_row", "08:00", "08:10"),
        update("in_stop_row", "08:30", "08:40", trip_schedule_relationship="CANCELED"),
        # The delay of the cancelled row itself is not used after the return.
        update("back", "08:30", "08:40", trip_schedule_relationship="CANCELED"),
        update("back", "09:00", "09:10", **no_delay),
        update("cancelled_no_arrival", "07:50", "07:55"),
        update("cancelled_no_arrival", "08:20", None, **no_delay),
        cancel("cancelled_no_arrival", at("08:30"), "CANCELED"),
        *(update(f"message_{x}", "08:00", "08:10") for x in MESSAGES),
        *(cancel(f"message_{x}", at("08:30"), x) for x in MESSAGES),
        # The same trip on two service dates, cancelled on one of them
        gs.train("first_day", yesterday, stop_id="CBD"),
        cancel("first_day", yesterday + HOUR, "CANCELED"),
        update("first_day", "08:00", "08:10"),
        gs.train("second_day", yesterday, stop_id="CBD"),
        update("second_day", "08:00", "08:10"),
        cancel("second_day", at("08:30"), "CANCELED"),
        # Skipped stops
        update("skipped", "08:00", "08:10", arrival_delay_seconds=400),
        update(
            "skipped", "08:30", None, stop_schedule_relationship="SKIPPED", **no_delay
        ),
        update("unskipped", "08:00", "08:40", stop_schedule_relationship="SKIPPED"),
        update("unskipped", "08:30", "08:40", stop_schedule_relationship=None),
        # Latest published delay and arrival time
        update("cleared", "08:00", "08:10", arrival_delay_seconds=400),
        update("cleared", "08:30", "08:10", **no_delay),
        update("too_early", "08:00", "08:40"),
        update("too_early", "08:50", "08:40", **no_delay),
        update("arrival_moved", "08:00", "08:10"),
        update("arrival_moved", "08:30", "09:05", **no_delay),
        update("arrival_removed", "07:50", "07:55"),
        update("arrival_removed", "08:20", None, **no_delay),
        update("no_arrival", "07:50", None),
        update("no_arrival", "08:20", None, **no_delay),
        update("lead_15_0", "08:00", "08:15"),
        update("lead_15_1", "08:00", "08:15:06"),
        update("rerouted", "08:00", "08:40"),
        update("rerouted", "08:30", "08:40", route_id="T9_a"),
        # Days
        seen("midnight", at("23:59:59") + timedelta(minutes=5)),
        seen("april_first_pass", s.utc("2026-04-04T15:30")),
        seen("april_second_pass", s.utc("2026-04-04T16:30")),
    ]
    return rows


RAIN_TRAINS = (
    *("07:30", "07:59:59", "08:00", "08:30"),
    *("09:30", "10:30", "11:30", "12:30", "14:30", "15:30", "23:30"),
)
BAND_TRAINS = {
    "06:59": g.OFF_PEAK,
    "07:00": "AM_PEAK",
    "09:29": "AM_PEAK",
    "09:30": g.OFF_PEAK,
    "16:29": g.OFF_PEAK,
    "16:30": "PM_PEAK",
    "18:59": "PM_PEAK",
    "19:00": g.OFF_PEAK,
}
MESSAGES = ("SCHEDULED", "REPLACEMENT", None)


def _write_hazards(bronze: Path) -> None:
    def write(time: str, *rows: dict[str, Any]) -> None:
        s.write_batch(bronze, c.RAW_HAZARDS, at(time), rows)

    old = s.hazard_row(
        at("07:50"), hazard_id="old", created_ts_utc=s.utc("2023-05-01T00:00")
    )
    write(
        "08:07",
        old,
        s.hazard_row(at("08:01"), hazard_id="no_creation", created_ts_utc=None),
        s.hazard_row(at("08:01"), hazard_id="inside", **south_of_campbelltown(44.9)),
        s.hazard_row(at("08:01"), hazard_id="outside", **south_of_campbelltown(45.1)),
    )
    s.write_manifest(bronze, c.RAW_HAZARDS, at("09:07"), "FAILED")
    updated = {"hazard_id": "updated", "created_ts_utc": at("11:00")}
    write(
        "11:07",
        old,
        s.hazard_row(at("11:01"), hazard_id="new", created_ts_utc=at("09:30")),
        s.hazard_row(at("11:01"), **updated, road_name="First", is_major=True),
        s.hazard_row(at("11:05"), hazard_id="created_late", created_ts_utc=at("12:00")),
    )
    write("11:37", s.hazard_row(at("11:31"), **updated, road_name="Second"))


@pytest.fixture(scope="module")
def lake(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("rules")
    gs.write_static(root / "bronze", gs.sydney("2026-12-21T12:00"), STOPS)
    s.write_batch(root / "bronze", c.RAW_WEATHER, WEATHER_CAPTURE, _weather_rows())
    gs.write_trains(root / "bronze", _train_rows())
    _write_hazards(root / "bronze")
    gs.build(root / "bronze", root / "lake")
    return root / "lake"


@pytest.fixture(scope="module")
def trains(lake: Path) -> dict[str, dict[str, Any]]:
    """Rows of service date 22 December at stop CBD, by trip."""
    return {
        row["trip_id"]: row
        for row in gs.read(lake, g.FACT_TRAINS)
        if row["service_date"] == date(2026, 12, 22) and row["stop_id"] == "CBD"
    }


@pytest.fixture(scope="module")
def view(lake: Path) -> dict[str, dict[str, Any]]:
    return {row["trip_id"]: row for row in gs.read(lake, g.VIEW_RAIN_DELAY)}


@pytest.fixture(scope="module")
def weather(lake: Path) -> dict[datetime, dict[str, Any]]:
    return {
        row["event_ts_utc"]: row
        for row in gs.read(lake, g.FACT_WEATHER)
        if row["corridor_code"] == "SYD_CBD"
    }


def test_rain_belongs_to_the_hour_before_its_label(
    weather: dict, view: dict[str, dict[str, Any]]
) -> None:
    """The label 08:00 is the rain from 07:00 to 08:00; other values are instant."""
    assert {t: view[f"rain_{t}"]["rain_mm"] for t in RAIN_TRAINS[:4]} == {
        "07:30": 2.0,
        "07:59:59": 2.0,
        "08:00": 0.0,
        "08:30": 0.0,
    }
    assert view["rain_07:59:59"]["weather_hour_utc"] == at("07:00")
    assert view["rain_08:00"]["weather_hour_utc"] == at("08:00")
    # 22:00 on 21 December has temperature 0, so 07:00 has 9.
    assert view["rain_07:30"]["temperature_c"] == 9.0
    assert view["rain_07:30"]["wind_speed_kmh"] == 109.0
    # The label 00:00 is the last hour of the day before.
    last_hour = weather[gs.sydney("2026-12-21T23:00")]
    assert (last_hour["rain_mm"], last_hour["date_key"]) == (1.0, 20261221)
    assert last_hour["time_key"] == 46


def test_rain_bands(weather: dict) -> None:
    columns = ("rain_mm", "rain_band", "rain_band_sort")
    bands = {
        t: tuple(weather[at(t)][column] for column in columns)
        for t in ("08:00", "09:00", "10:00", "11:00", "12:00")
    }
    assert bands == {
        "08:00": (0.0, "NONE", 1),
        "09:00": (0.1, "LIGHT", 2),
        "10:00": (0.99, "LIGHT", 2),
        "11:00": (1.0, "MODERATE_PLUS", 3),
        "12:00": (None, None, None),
    }


def test_missing_and_forecast_rain(lake: Path, weather: dict, view: dict) -> None:
    # 15:00 is missing: 14:00 takes no rain from 16:00 and is not a forecast.
    assert at("15:00") not in weather
    assert weather[at("14:00")]["rain_mm"] is None
    assert weather[at("14:00")]["is_forecast"] is False
    assert "rain_14:30" not in view
    assert "rain_15:30" not in view  # no weather row at all
    assert "rain_12:30" not in view  # rain is NULL in the source
    # 23:00 is observed, but its rain was still a forecast at 23:55.
    assert weather[at("23:00")]["is_forecast"] is True
    assert weather[at("22:00")]["is_forecast"] is False
    assert "rain_23:30" not in view
    # The last hour of a corridor has no rain value yet; it is never 0 mm.
    [last] = [
        row
        for row in gs.read(lake, g.FACT_WEATHER)
        if row["corridor_code"] == "SYD_PARRAMATTA"
        and row["event_ts_utc"] == at("07:00")
    ]
    assert (last["rain_mm"], last["is_forecast"]) == (None, False)
    assert "stop_PAR" not in view


def test_line_comes_from_the_train(trains: dict) -> None:
    """The platform's first line is T1, whatever the train is."""
    assert {
        route: (row["line_code"], row["service_group"])
        for route in gs.ROUTES
        for row in [trains[f"line_{route}"]]
    } == {
        "T1_a": ("T1", "SUBURBAN"),
        "T9_a": ("T9", "SUBURBAN"),
        "CCN_a": ("CCN", "INTERCITY"),
        "NR_a": ("Non Revenue", "NON_PASSENGER"),
        "OOS_a": ("Out Of Service", "NON_PASSENGER"),
    }
    assert trains["rerouted"]["line_code"] == "T9"


def test_late_means_more_than_five_minutes(trains: dict) -> None:
    assert {
        delay: trains[f"delay_{delay}"]["is_delayed_gt_5min"]
        for delay in (300, 301, 0, -60, None)
    } == {300: False, 301: True, 0: False, -60: False, None: None}


def test_cancellation_is_decided_per_stop(lake: Path, trains: dict) -> None:
    rows = gs.read(lake, g.FACT_TRAINS)
    cancelled = {
        (row["trip_id"], row["service_date"].day, row["stop_id"])
        for row in rows
        if row["is_cancelled"]
    }
    assert cancelled == {
        ("cancelled", 22, "CBD"),
        ("shortened", 22, "PAR"),
        ("in_stop_row", 22, "CBD"),
        ("cancelled_no_arrival", 22, "CBD"),
        ("first_day", 21, "CBD"),
        ("second_day", 22, "CBD"),
    }
    for row in rows:
        if row["is_cancelled"]:
            assert row["latest_observed_delay_seconds"] is None
            assert row["delay_snapshot_ts_utc"] is None
            assert row["is_delayed_gt_5min"] is None
            assert row["prediction_lead_minutes"] is None
    assert trains["cancelled_no_arrival"]["arrival_time_utc"] is None
    assert trains["cancelled_no_arrival"]["event_ts_utc"] == at("08:20")
    assert trains["back"]["latest_observed_delay_seconds"] is None
    # The stop came back without a new delay: the old one is not used.
    assert trains["shortened"]["latest_observed_delay_seconds"] is None
    assert trains["reinstated"]["latest_observed_delay_seconds"] == 60


def test_skipped_stops(trains: dict) -> None:
    skipped = trains["skipped"]
    assert skipped["is_stop_skipped"] is True
    for column in (
        "latest_observed_delay_seconds",
        "is_delayed_gt_5min",
        "delay_snapshot_ts_utc",
        "prediction_lead_minutes",
        "arrival_time_utc",
    ):
        assert skipped[column] is None, column
    assert skipped["event_ts_utc"] == at("08:30")
    assert trains["unskipped"]["is_stop_skipped"] is False


def test_latest_published_delay_and_arrival(trains: dict) -> None:
    def result(trip: str) -> tuple:
        row = trains[trip]
        lead = row["prediction_lead_minutes"]
        return (
            row["latest_observed_delay_seconds"],
            row["delay_snapshot_ts_utc"],
            row["event_ts_utc"],
            None if lead is None else round(lead, 6),
            row["is_in_on_time_rate"],
        )

    assert result("cleared") == (400, at("08:00"), at("08:10"), 10.0, True)
    assert result("too_early") == (60, at("08:00"), at("08:40"), 40.0, False)
    assert result("arrival_moved") == (60, at("08:00"), at("09:05"), 65.0, False)
    assert result("arrival_removed") == (60, at("07:50"), at("07:55"), 5.0, True)
    assert result("no_arrival") == (60, at("07:50"), at("07:50"), None, True)
    assert result("lead_15_0") == (60, at("08:00"), at("08:15"), 15.0, True)
    assert result("lead_15_1") == (60, at("08:00"), at("08:15:06"), 15.1, False)
    assert trains["cleared"]["latest_snapshot_ts_utc"] == at("08:30")
    assert trains["cleared"]["snapshot_count"] == 2


def test_on_time_filter(trains: dict, view: dict) -> None:
    expected = {
        "line_T1_a": True,
        "line_CCN_a": True,
        "line_NR_a": False,
        "line_OOS_a": False,
        "cancelled": False,
        "skipped": False,
        "delay_None": False,
        "lead_15_1": False,
    }
    assert {t: trains[t]["is_in_on_time_rate"] for t in expected} == expected
    assert {trip: trip in view for trip in expected} == expected


def test_corridors(lake: Path) -> None:
    stations = {row["stop_id"]: row for row in gs.read(lake, g.DIM_STATION)}
    assert {stop: row["corridor_code"] for stop, row in stations.items()} == {
        "CBD": "SYD_CBD",
        "PAR": "SYD_PARRAMATTA",
        "GOSFORD": OUTSIDE,  # 38 km away, but no T line
        "KM_44_9": "SYD_CAMPBELLTOWN",
        "KM_45_1": OUTSIDE,
        # On its own, GROUP_2 is nearer to Parramatta and has no T line.
        "GROUP_1": "SYD_CBD",
        "GROUP_2": "SYD_CBD",
        "HALF": "SYD_CBD",
        "HALF_1": "SYD_CBD",
        "DEPOT": OUTSIDE,
    }
    assert {stop: row["route_line"] for stop, row in stations.items()} == {
        "CBD": "T1",
        "PAR": "T1",
        "GOSFORD": "CCN",
        "KM_44_9": "T1",
        "KM_45_1": "T1",
        "GROUP_1": "T3",
        "GROUP_2": "BMT",
        "HALF": "T1",
        "HALF_1": "T1",
        "DEPOT": None,
    }
    assert (stations["HALF"]["lat"], stations["HALF"]["lon"]) == (None, None)
    assert stations["GROUP_1"]["station_id"] == "GROUP"
    assert stations["CBD"]["station_id"] == "CBD"
    assert stations["KM_45_1"]["distance_to_corridor_km"] == pytest.approx(45.1)


def test_date_and_commute_band(lake: Path, trains: dict) -> None:
    times = {row["time_key"]: row for row in gs.read(lake, g.DIM_TIME_HOUR)}
    assert {
        t: times[trains[f"band_{t}"]["time_key"]]["commute_band"] for t in BAND_TRAINS
    } == BAND_TRAINS
    order = {(row["commute_band"], row["commute_band_sort"]) for row in times.values()}
    assert order == {("AM_PEAK", 1), ("PM_PEAK", 2), (g.OFF_PEAK, 3)}
    midnight = trains["midnight"]
    assert midnight["service_date"] == date(2026, 12, 22)
    assert (midnight["date_key"], midnight["time_key"]) == (20261223, 0)


def test_daylight_saving_days(lake: Path, weather: dict, view: dict) -> None:
    hours = Counter(row["date_key"] for row in weather.values())
    assert hours[20260405] == 25  # 02:00 occurs twice
    assert hours[20261004] == 23  # 02:00 does not exist
    first, second = s.utc("2026-04-04T15:00"), s.utc("2026-04-04T16:00")
    assert weather[first]["time_key"] == weather[second]["time_key"] == 4
    assert view["april_first_pass"]["rain_mm"] == 0.0
    assert view["april_second_pass"]["rain_mm"] == 3.0
    # Only the UTC hour tells the two apart, so a report counts rainy hours by it.
    assert view["april_first_pass"]["weather_hour_utc"] == first
    assert view["april_second_pass"]["weather_hour_utc"] == second


def test_rerun_in_another_time_zone_changes_nothing(
    lake: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The data includes both days on which daylight saving changes."""
    shutil.copytree(lake, tmp_path / "lake")
    monkeypatch.setenv("TZ", "America/New_York")
    gs.build_gold(lake.parent / "bronze", tmp_path / "lake")
    gs.assert_same_gold(lake, tmp_path / "lake")


def test_independent_calculation_agrees(lake: Path, history: Path) -> None:
    """The synthetic cases are rarer than anything in the real fixture."""
    for root in (lake.parent, history.parent):
        assert differences(root / "bronze", root / "lake") == {}


def test_hazard_hours(lake: Path) -> None:
    rows = gs.read(lake, g.FACT_HAZARDS)
    hours = {
        name: sorted(
            (
                (row["event_ts_utc"] + timedelta(hours=11)).hour,
                row["was_captured"],
                row["is_first_hour"],
            )
            for row in rows
            if row["hazard_id"] == name
        )
        for name in {row["hazard_id"] for row in rows}
    }
    assert hours == {
        # From the first capture, not from 2023. The run at 09:07 failed.
        "old": [
            (8, True, False),
            (9, False, False),
            (10, False, False),
            (11, True, False),
        ],
        "new": [(9, False, True), (10, False, False), (11, True, False)],
        "updated": [(11, True, True)],
        "no_creation": [(8, True, False)],
        "created_late": [(11, True, False)],
        "inside": [(8, True, True)],
        "outside": [(8, True, True)],
    }


def test_hazard_attributes(lake: Path) -> None:
    rows = {row["hazard_id"]: row for row in gs.read(lake, g.FACT_HAZARDS)}
    assert rows["inside"]["corridor_code"] == "SYD_CAMPBELLTOWN"
    assert rows["outside"]["corridor_code"] == OUTSIDE
    assert rows["updated"]["road_name"] == "Second"
    assert rows["updated"]["is_major"] is False
    assert rows["updated"]["last_seen_ts_utc"] == at("11:37")
    assert (rows["old"]["date_key"], rows["old"]["time_key"] % 2) == (20261222, 0)


# --- Station history ---------------------------------------------------------

CAPTURES = [
    datetime(2026, 12, day, 1, 0, 0, 999_999, tzinfo=UTC) for day in (18, 19, 20, 21)
]
SECOND = timedelta(seconds=1)


def _history_stops() -> list[list[dict[str, Any]]]:
    """Stops of each capture."""
    parent = {"stop_id": "PARENT"}
    swapped = {"stop_id": "SWAPPED", "parent_station": "PARENT"}
    before = {**swapped, "stop_name": "T1", "route_lines": None}
    after = {**swapped, "stop_name": None, "route_lines": "T1"}
    steady = {"stop_id": "STEADY"}
    renamed = {"stop_id": "RENAMED", "stop_name": "New"}
    return [
        [
            parent,
            before,
            steady,
            {"stop_id": "RENAMED", "stop_name": "Old"},
            {"stop_id": "RETURNS"},
            {"stop_id": "CLOSED"},
        ],
        [
            parent,
            after,
            # Another line, but the first line stays T1.
            steady | {"route_lines": "T1,T2"},
            renamed,
            {"stop_id": "CLOSED"},
        ],
        [parent, after, steady, renamed, {"stop_id": "RETURNS"}, {"stop_id": "CLOSED"}],
        # Another parent station, which is not a tracked column.
        [
            parent,
            after,
            steady | {"parent_station": "PARENT"},
            renamed,
            {"stop_id": "RETURNS"},
        ],
    ]


def _write_history(bronze: Path, captures: slice = slice(None)) -> None:
    both = list(zip(CAPTURES, _history_stops(), strict=True))
    for i, (captured, stops) in list(enumerate(both))[captures]:
        # T9_a is renamed in the last capture, and T1_a only exists in the first.
        routes = {"T9_a": ("T4" if i == 3 else "T9", "")}
        if i == 0:
            routes["T1_a"] = ("T1", "")
        gs.write_static(bronze, captured, stops, routes)


@pytest.fixture(scope="module")
def history(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("history")
    _write_history(root / "bronze")
    # Only for the independent calculation, which needs rows in every source.
    hour = s.utc("2026-12-18T02:00")
    s.write_batch(root / "bronze", c.RAW_WEATHER, CAPTURES[1], [s.weather_row(hour)])
    s.write_batch(root / "bronze", c.RAW_HAZARDS, CAPTURES[1], [s.hazard_row(hour)])
    gs.write_trains(
        root / "bronze",
        [
            gs.train("first", CAPTURES[0] - HOUR, stop_id="RENAMED"),
            gs.train("before", CAPTURES[1] - SECOND, stop_id="RENAMED"),
            gs.train("exact", CAPTURES[1], stop_id="RENAMED", route_id="T9_a"),
            gs.train("in_gap", CAPTURES[1] + HOUR, stop_id="RETURNS"),
            gs.train("returned", CAPTURES[2] + HOUR, stop_id="RETURNS"),
            gs.train("closed", CAPTURES[3] + HOUR, stop_id="CLOSED"),
        ],
    )
    gs.build(root / "bronze", root / "lake")
    return root / "lake"


def test_station_versions(history: Path) -> None:
    periods: dict[str, list[tuple]] = {}
    for row in gs.read(history, g.DIM_STATION):
        assert row["is_current"] is (row["valid_to_utc"] is None)
        periods.setdefault(row["stop_id"], []).append(
            (row["valid_from_utc"], row["valid_to_utc"])
        )
    one, two, three, four = CAPTURES
    assert {stop: sorted(p, key=lambda x: x[0]) for stop, p in periods.items()} == {
        "PARENT": [(one, None)],
        "STEADY": [(one, None)],
        "RENAMED": [(one, two), (two, None)],
        "SWAPPED": [(one, two), (two, None)],
        "RETURNS": [(one, two), (three, None)],
        "CLOSED": [(one, four)],
    }


def test_untracked_columns_come_from_the_last_capture(history: Path) -> None:
    [row] = [r for r in gs.read(history, g.DIM_STATION) if r["stop_id"] == "STEADY"]
    assert row["station_id"] == "PARENT"


def test_station_key_cuts_microseconds(history: Path) -> None:
    [row] = [r for r in gs.read(history, g.DIM_STATION) if r["stop_id"] == "STEADY"]
    milliseconds = int(datetime(2026, 12, 18, 1, tzinfo=UTC).timestamp()) * 1000 + 999
    expected = hashlib.md5(f"STEADY|{milliseconds}".encode()).hexdigest()
    assert row["station_sk"] == expected


def test_trains_find_their_station_version(history: Path) -> None:
    versions = {
        row["station_sk"]: (row["stop_name"], row["valid_from_utc"])
        for row in gs.read(history, g.DIM_STATION)
    }
    trains = {row["trip_id"]: row for row in gs.read(history, g.FACT_TRAINS)}
    assert {trip: versions[row["station_sk"]] for trip, row in trains.items()} == {
        "first": ("Old", CAPTURES[0]),  # before the first capture
        "before": ("Old", CAPTURES[0]),
        "exact": ("New", CAPTURES[1]),
        "in_gap": ("Stop", CAPTURES[0]),
        "returned": ("Stop", CAPTURES[2]),
        "closed": ("Stop", CAPTURES[0]),
    }
    # The newest name of a route wins, and old routes are still known.
    assert trains["exact"]["line_code"] == "T4"
    assert trains["first"]["line_code"] == "T1"


# --- A later timetable does not move a station in or out ----------------------

GOSFORD = {"latitude": -33.4235, "longitude": 151.3411}  # 38 km from Hornsby
REVIEWED = ("BACK", "GAINS", "LOSES", "NO_ROW")


def _scope_stops() -> list[list[dict[str, Any]]]:
    """Stops of three captures. FAR is beyond the distance limit in all."""
    station = {"stop_id": "GAINS", **GOSFORD, "route_lines": "CCN"}
    platform = {"stop_id": "GAINS_1", "parent_station": "GAINS", **GOSFORD}
    far = {"stop_id": "FAR", **south_of_campbelltown(60.0)}
    # The station NO_ROW has no row of its own.
    no_row = {"stop_id": "NO_ROW_1", "parent_station": "NO_ROW"}
    later = [
        station,
        # The new line is only at the platform: the whole station is compared.
        platform | {"route_lines": "CCN,T9"},
        {"stop_id": "LOSES", "route_lines": "CCN"},
        far | {"route_lines": "SCO,T4"},
        no_row | {"route_lines": "CCN,T2"},
        {"stop_id": "NEW", "route_lines": "T2"},
    ]
    return [
        [
            station,
            platform | {"route_lines": "CCN"},
            {"stop_id": "LOSES", "route_lines": "T1"},
            far | {"route_lines": "SCO"},
            no_row | {"route_lines": "CCN"},
            {"stop_id": "BACK", "route_lines": "T1"},
        ],
        later,
        # BACK was missing from one capture and returns without its T line.
        [*later, {"stop_id": "BACK", "route_lines": "CCN"}],
    ]


@pytest.fixture(scope="module")
def scope(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("scope")
    for captured, stops in zip(CAPTURES, _scope_stops(), strict=False):
        gs.write_static(root / "bronze", captured, stops)
    # Only for the independent calculation, which needs rows in every source.
    hour = s.utc("2026-12-18T02:00")
    s.write_batch(root / "bronze", c.RAW_WEATHER, CAPTURES[1], [s.weather_row(hour)])
    s.write_batch(root / "bronze", c.RAW_HAZARDS, CAPTURES[1], [s.hazard_row(hour)])
    gs.write_trains(
        root / "bronze", [gs.train("later", CAPTURES[1] + HOUR, stop_id="GAINS_1")]
    )
    with pytest.MonkeyPatch.context() as patch:
        patch.setattr(c, "REVIEWED_STATION_SCOPE", REVIEWED)
        gs.build(root / "bronze", root / "lake")
    return root


def test_first_capture_decides_the_scope(scope: Path) -> None:
    one, two, three = CAPTURES[:3]
    rows = gs.read(scope / "lake", g.DIM_STATION)
    stations = {
        (row["stop_id"], row["valid_from_utc"]): (
            row["corridor_code"],
            row["is_sydney_trains_tline"],
            row["route_line"],
        )
        for row in rows
    }
    assert stations == {
        # T9 arrives in the second capture: a new first line, the same corridor.
        ("GAINS", one): (OUTSIDE, False, "CCN"),
        ("GAINS_1", one): (OUTSIDE, False, "CCN"),
        ("GAINS_1", two): (OUTSIDE, False, "T9"),
        ("LOSES", one): ("SYD_CBD", True, "T1"),
        ("LOSES", two): ("SYD_CBD", True, "CCN"),
        ("FAR", one): (OUTSIDE, False, "SCO"),
        ("FAR", two): (OUTSIDE, False, "T4"),
        ("NO_ROW_1", one): (OUTSIDE, False, "CCN"),
        ("NO_ROW_1", two): (OUTSIDE, False, "T2"),
        ("BACK", one): ("SYD_CBD", True, "T1"),
        ("BACK", three): ("SYD_CBD", True, "CCN"),
        # A station that is new in a later capture is decided by that capture.
        ("NEW", two): ("SYD_CBD", True, "T2"),
    }
    # The train after the second capture joins the version that has T9.
    [train] = gs.read(scope / "lake", g.FACT_TRAINS)
    [version] = [row for row in rows if row["station_sk"] == train["station_sk"]]
    assert (version["stop_id"], version["valid_from_utc"]) == ("GAINS_1", two)
    assert version["corridor_code"] == OUTSIDE
    assert differences(scope / "bronze", scope / "lake") == {}


def test_unreviewed_scope_change_stops_the_build(
    scope: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    for folder in ("bronze", "lake"):
        shutil.copytree(scope / folder, tmp_path / folder)
    before = gs.versions(tmp_path / "lake")
    monkeypatch.setattr(c, "REVIEWED_STATION_SCOPE", ("BACK", "LOSES", "NO_ROW"))
    with pytest.raises(RuntimeError) as failure:
        gs.build_gold(tmp_path / "bronze", tmp_path / "lake")
    message = str(failure.value)
    assert "src/quality/contracts.py: GAINS Stop (38." in message
    assert "FAIL 1 assert_station_scope_is_reviewed" in message
    assert gs.versions(tmp_path / "lake") == before
    # FAR also changed, but beyond the limit no corridor depends on it.
    monkeypatch.setattr(c, "REVIEWED_STATION_SCOPE", ())
    with pytest.raises(RuntimeError) as failure:
        gs.build_gold(tmp_path / "bronze", tmp_path / "lake")
    [named, _] = str(failure.value).split(": ", 1)[1].split("\n", 1)
    assert [station.split(" (")[0] for station in named.split("; ")] == [
        "BACK Stop",
        "GAINS Stop",
        "LOSES Stop",
        "NO_ROW Stop",
    ]


# --- Runs that follow each other ---------------------------------------------


def test_later_runs_equal_one_full_run(tmp_path: Path) -> None:
    """New snapshots, a new station version and observed weather after a forecast."""
    steps, once = tmp_path / "steps", tmp_path / "once"
    arrival = CAPTURES[1] + timedelta(hours=2, minutes=5)
    hours = [CAPTURES[1].replace(microsecond=0, hour=h) for h in range(1, 6)]

    def first(bronze: Path) -> None:
        _write_history(bronze, slice(0, 2))
        rows = [s.weather_row(hour, precipitation=0.0) for hour in hours]
        s.write_batch(bronze, c.RAW_WEATHER, CAPTURES[1], rows)
        gs.write_trains(
            bronze,
            [
                seen("seen_twice", arrival, stop_id="STEADY"),
                seen("other_stop", arrival, stop_id="RETURNS"),
            ],
        )
        s.write_batch(bronze, c.RAW_HAZARDS, CAPTURES[1], [s.hazard_row(hours[0])])

    def second(bronze: Path) -> None:
        _write_history(bronze, slice(2, 4))
        rows = [s.weather_row(hour, precipitation=4.0) for hour in hours]
        s.write_batch(bronze, c.RAW_WEATHER, CAPTURES[2], rows)
        later = arrival + timedelta(minutes=30)
        gs.write_trains(
            bronze,
            [
                gs.train(
                    "seen_twice", later, stop_id="STEADY", arrival_delay_seconds=900
                )
            ],
        )
        s.write_batch(bronze, c.RAW_HAZARDS, CAPTURES[2], [s.hazard_row(hours[0])])

    first(steps / "bronze")
    gs.build(steps / "bronze", steps / "lake")
    assert gs.read(steps / "lake", g.VIEW_RAIN_DELAY) == []  # only a forecast
    second(steps / "bronze")
    silver = [source.silver_table for source in c.SOURCES]
    s.build_silver(steps / "bronze", steps / "lake")
    before = gs.versions(steps / "lake", silver)
    counts = gs.build_gold(steps / "bronze", steps / "lake")
    assert gs.versions(steps / "lake", silver) == before  # Gold only reads Silver

    first(once / "bronze")
    second(once / "bronze")
    assert gs.build(once / "bronze", once / "lake") == counts
    gs.assert_same_gold(steps / "lake", once / "lake")

    rows = {row["trip_id"]: row for row in gs.read(steps / "lake", g.FACT_TRAINS)}
    assert rows["seen_twice"]["latest_observed_delay_seconds"] == 900
    assert rows["seen_twice"]["snapshot_count"] == 2
    view = gs.read(steps / "lake", g.VIEW_RAIN_DELAY)
    assert {row["trip_id"]: row["rain_mm"] for row in view} == {
        "seen_twice": 4.0,
        "other_stop": 4.0,
    }
