"""Second calculation of the Gold tables, to compare with the stored ones.

Uses pandas and the Delta and Bronze files only. It must not import the pipeline
or read its SQL, and it uses other methods on purpose: the spherical law of
cosines, weather by time range, and station versions by comparing captures.

    python -m tests.gold_independent_check <bronze_root> <lakehouse_root>
"""

from __future__ import annotations

import calendar
import csv
import gzip
import hashlib
import io
import json
import math
import re
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

import deltalake
import pandas as pd

from src.quality.gold_contracts import NSW_PUBLIC_HOLIDAYS

SYDNEY = "Australia/Sydney"
CENTRES = {
    "SYD_CBD": (-33.8688, 151.2093),
    "SYD_PARRAMATTA": (-33.8151, 151.0011),
    "SYD_HORNSBY": (-33.7025, 151.0994),
    "SYD_CAMPBELLTOWN": (-34.0650, 150.8142),
}
OUTSIDE = "OUTSIDE_SYD_CORRIDORS"
CORRIDOR_NAMES = {
    "SYD_CBD": "Sydney CBD",
    "SYD_PARRAMATTA": "Parramatta",
    "SYD_HORNSBY": "Hornsby",
    "SYD_CAMPBELLTOWN": "Campbelltown",
    OUTSIDE: "Outside the corridors",
}
RAIN_ORDER = {"NONE": 1, "LIGHT": 2, "MODERATE_PLUS": 3}
NOT_PASSENGER = ("Non Revenue", "Out Of Service")
SUBURBAN = re.compile(r"T[1-9]")
HOUR = timedelta(hours=1)
TRAIN_KEY = ["trip_id", "service_date", "stop_id"]
KEYS = {
    "dim_date": ["date_key"],
    "dim_time_hour": ["time_key"],
    "dim_corridor": ["corridor_code"],
    "dim_station_scd2": ["station_sk"],
    "fact_weather_hourly": ["corridor_code", "event_ts_utc"],
    "fact_train_delays": TRAIN_KEY,
    "fact_traffic_hazards": ["hazard_id", "event_ts_utc"],
    "vw_rain_vs_train_delay_impact": TRAIN_KEY,
}


def differences(bronze_root: Path, lakehouse_root: Path) -> dict[str, int]:
    """Number of different values per table and column; empty when all agree."""
    found: dict[str, int] = {}
    for table, expected in calculate(bronze_root, lakehouse_root).items():
        key = KEYS[table]
        actual = _delta(lakehouse_root, table)
        if set(actual.columns) != set(expected.columns):
            found[f"{table} columns"] = len(set(actual.columns) ^ set(expected.columns))
            continue
        both = expected.merge(
            actual, on=key, how="outer", suffixes=("", "_gold"), indicator=True
        )
        if len(both) != len(actual) or (both["_merge"] != "both").any():
            found[f"{table} rows"] = int((both["_merge"] != "both").sum())
        both = both[both["_merge"] == "both"]
        for column in expected.columns.difference(key):
            left, right = both[column], both[f"{column}_gold"]
            if pd.api.types.is_float_dtype(right):
                same = (left.astype(float) - right).abs() < 1e-6
            else:
                same = (left == right).fillna(False).astype(bool)
            wrong = int((~(same | (left.isna() & right.isna()))).sum())
            if wrong:
                found[f"{table}.{column}"] = wrong
    return found


def calculate(bronze_root: Path, lakehouse_root: Path) -> dict[str, pd.DataFrame]:
    dates, times = _dates(), _times()
    stations = _stations(bronze_root)
    weather = _weather(_delta(lakehouse_root, "silver_weather_hourly"))
    trains = _trains(bronze_root, lakehouse_root, stations)
    return {
        "dim_date": dates,
        "dim_time_hour": times,
        "dim_corridor": _corridors(),
        "dim_station_scd2": stations,
        "fact_weather_hourly": weather,
        "fact_train_delays": trains,
        "fact_traffic_hazards": _hazards(lakehouse_root),
        "vw_rain_vs_train_delay_impact": _view(trains, stations, weather, dates, times),
    }


def _delta(root: Path, table: str) -> pd.DataFrame:
    arrow = deltalake.DeltaTable(root / table).to_pyarrow_table(engine="datafusion")
    return arrow.to_pandas(date_as_object=True, integer_object_nulls=True)


def _dates() -> pd.DataFrame:
    seasons = ["Summer", "Autumn", "Winter", "Spring"]
    rows = []
    day = date(2023, 7, 1)
    while day <= date(2027, 6, 30):
        weekend = day.isoweekday() > 5
        holiday = NSW_PUBLIC_HOLIDAYS.get(day)
        rows.append(
            {
                "date_key": int(f"{day:%Y%m%d}"),
                "calendar_date": day,
                "calendar_year": day.year,
                "month_number": day.month,
                "month_name": calendar.month_name[day.month],
                "day_of_week_number": day.isoweekday(),
                "day_name": calendar.day_name[day.weekday()],
                "financial_year": f"FY{day.year + (day.month > 6)}",
                "financial_quarter": (day.month - 7) % 12 // 3 + 1,
                "season": seasons[day.month % 12 // 3],
                "season_sort": 1 + seasons.index(seasons[day.month % 12 // 3]),
                "is_weekend": weekend,
                "is_nsw_public_holiday": holiday is not None,
                "public_holiday_name": holiday,
                "is_working_day": not weekend and holiday is None,
            }
        )
        day += timedelta(days=1)
    return pd.DataFrame(rows)


def _times() -> pd.DataFrame:
    rows = []
    for key in range(48):
        minutes = key * 30
        band = "OFF_PEAK"
        if 7 * 60 <= minutes < 9 * 60 + 30:
            band = "AM_PEAK"
        elif 16 * 60 + 30 <= minutes < 19 * 60:
            band = "PM_PEAK"
        rows.append(
            {
                "time_key": key,
                "hour_of_day": minutes // 60,
                "hour_label": f"{minutes // 60:02d}:00",
                "half_hour_label": f"{minutes // 60:02d}:{minutes % 60:02d}",
                "commute_band": band,
                "commute_band_sort": {"AM_PEAK": 1, "PM_PEAK": 2}.get(band, 3),
            }
        )
    return pd.DataFrame(rows)


def _corridors() -> pd.DataFrame:
    rows = enumerate(CORRIDOR_NAMES.items(), start=1)
    return pd.DataFrame(
        [
            {"corridor_code": code, "corridor_name": name, "corridor_sort": position}
            for position, (code, name) in rows
        ]
    )


def _nearest(latitude: float, longitude: float) -> tuple[float, str]:
    """Distance to the nearest corridor centre, by the spherical law of cosines."""
    a, b = math.radians(latitude), math.radians(longitude)
    distances = []
    for code, centre in CENTRES.items():
        x, y = (math.radians(value) for value in centre)
        cosine = math.sin(a) * math.sin(x) + math.cos(a) * math.cos(x) * math.cos(b - y)
        distances.append((6371.0088 * math.acos(min(1.0, cosine)), code))
    return min(distances)


def _text(value: object) -> str | None:
    """None for a missing or empty value."""
    return None if pd.isna(value) or value == "" else str(value)


def _first_line(route_lines: object) -> str | None:
    labels = (_text(route_lines) or "").split(",")
    lines = sorted(x for x in labels if x and x not in NOT_PASSENGER)
    return min((x for x in lines if SUBURBAN.fullmatch(x)), default=None) or min(
        lines, default=None
    )


def _stations(bronze_root: Path) -> pd.DataFrame:
    """Walk through the captures in order and close or open versions."""
    captures = []
    for path in (bronze_root / "raw_tfnsw_static_stops").rglob("*.parquet"):
        stops = pd.read_parquet(path)
        captures.append((stops["snapshot_ts_utc"].iloc[0], stops))
    current: dict[str, dict] = {}
    closed: list[dict] = []
    # Station id -> has a suburban line in the first capture that lists it.
    suburban: dict[str, bool] = {}
    for captured, stops in sorted(captures, key=lambda capture: capture[0]):
        rows = _stops_of_capture(stops, suburban)
        for stop_id in [stop_id for stop_id in current if stop_id not in rows]:
            closed.append(current.pop(stop_id) | {"valid_to_utc": captured})
        for stop_id, row in rows.items():
            old = current.get(stop_id)
            tracked = ("stop_name", "route_line", "corridor_code", "lat", "lon")
            if old and all(old[name] == row[name] for name in tracked):
                row = row | {"valid_from_utc": old["valid_from_utc"]}
            else:
                if old:
                    closed.append(old | {"valid_to_utc": captured})
                row = row | {"valid_from_utc": captured}
            current[stop_id] = row | {"valid_to_utc": pd.NaT}
    frame = pd.DataFrame([*closed, *current.values()])
    frame["is_current"] = frame["valid_to_utc"].isna()
    frame["valid_to_utc"] = pd.to_datetime(frame["valid_to_utc"], utc=True)
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    frame["station_sk"] = [
        hashlib.md5(
            f"{stop}|{(start - epoch) // timedelta(milliseconds=1)}".encode()
        ).hexdigest()
        for stop, start in zip(frame["stop_id"], frame["valid_from_utc"], strict=True)
    ]
    return frame


def _position(stop: tuple) -> tuple[float | None, float | None]:
    """Both coordinates, or neither."""
    if math.isfinite(stop.latitude) and math.isfinite(stop.longitude):
        return stop.latitude, stop.longitude
    return None, None


def _stops_of_capture(
    stops: pd.DataFrame, suburban: dict[str, bool]
) -> dict[str, dict]:
    members: dict[str, list] = {}
    for stop in stops.itertuples():
        if _text(stop.stop_id):
            station = _text(stop.parent_station) or stop.stop_id
            members.setdefault(station, []).append(stop)
    rows = {}
    for station, platforms in members.items():
        located = [p for p in platforms if _position(p) != (None, None)]
        own = [p for p in located if p.stop_id == station] or located
        distance, corridor = _nearest(
            sum(p.latitude for p in own) / len(own),
            sum(p.longitude for p in own) / len(own),
        )
        if station not in suburban:
            suburban[station] = any(
                SUBURBAN.fullmatch(label)
                for p in platforms
                for label in (_text(p.route_lines) or "").split(",")
            )
        for p in platforms:
            rows[p.stop_id] = {
                "stop_id": p.stop_id,
                "stop_name": _text(p.stop_name),
                "station_id": station,
                "route_line": _first_line(p.route_lines),
                "corridor_code": (
                    corridor if suburban[station] and distance <= 45 else OUTSIDE
                ),
                "lat": _position(p)[0],
                "lon": _position(p)[1],
                "is_sydney_trains_tline": suburban[station],
                "distance_to_corridor_km": distance,
            }
    return rows


def _add_date_and_time(frame: pd.DataFrame) -> None:
    local = frame["event_ts_utc"].dt.tz_convert(SYDNEY)
    frame["date_key"] = (
        local.dt.year * 10_000 + local.dt.month * 100 + local.dt.day
    ).astype("int64")
    frame["time_key"] = (local.dt.hour * 2 + local.dt.minute // 30).astype("int64")


def _weather(silver: pd.DataFrame) -> pd.DataFrame:
    by_label = {
        (row.corridor_code, row.event_ts_utc): (row.precipitation, row.is_forecast)
        for row in silver.itertuples()
    }
    frame = silver[["corridor_code", "event_ts_utc"]].copy()
    frame["temperature_c"] = silver["temperature_2m"]
    frame["relative_humidity_pct"] = silver["relative_humidity_2m"]
    frame["wind_speed_kmh"] = silver["wind_speed_10m"]
    following = [
        by_label.get((corridor, label + HOUR), (math.nan, False))
        for corridor, label in zip(
            silver["corridor_code"], silver["event_ts_utc"], strict=True
        )
    ]
    frame["rain_mm"] = [rain for rain, _ in following]
    frame["is_forecast"] = [
        bool(own or later)
        for own, (_, later) in zip(silver["is_forecast"], following, strict=True)
    ]
    frame["rain_band"] = [
        None
        if pd.isna(rain)
        else ("NONE" if rain == 0 else "LIGHT" if rain < 1 else "MODERATE_PLUS")
        for rain in frame["rain_mm"]
    ]
    frame["rain_band_sort"] = frame["rain_band"].map(RAIN_ORDER).astype("Int64")
    _add_date_and_time(frame)
    return frame


def _route_names(bronze_root: Path) -> dict[str, str]:
    """The newest name of each route; file names sort by capture time."""
    folder = bronze_root / "_raw_payloads" / "raw_tfnsw_static_stops"
    names = {}
    for path in sorted(folder.rglob("*.gz"), key=lambda path: path.name):
        text = json.loads(gzip.decompress(path.read_bytes()))["routes_txt"]
        for row in csv.DictReader(io.StringIO(text)):
            short, long = row["route_short_name"], row["route_long_name"]
            names[row["route_id"].strip()] = short.strip() or long.strip()
    return names


def _last_cancellations(lakehouse_root: Path, silver: pd.DataFrame) -> dict:
    """(trip_id, service_date) -> time of the last cancellation."""
    quarantine = _delta(lakehouse_root, "silver_quarantine")
    messages = [
        json.loads(text)
        for text in quarantine.loc[
            quarantine["rule_failed"] == "TRAIN_NO_STOP_TIME_UPDATE", "raw_payload_json"
        ]
    ]
    found = [
        (m["trip_id"], pd.Timestamp(m["snapshot_ts_utc"]).tz_convert("UTC"))
        for m in messages
        if m["trip_schedule_relationship"] == "CANCELED"
    ]
    own = silver[silver["trip_schedule_relationship"] == "CANCELED"]
    found += list(zip(own["trip_id"], own["snapshot_ts_utc"], strict=True))
    last: dict = {}
    for trip, time in found:
        key = (trip, time.tz_convert(SYDNEY).date())
        last[key] = max(time, last.get(key, time))
    return last


def _trains(
    bronze_root: Path, lakehouse_root: Path, stations: pd.DataFrame
) -> pd.DataFrame:
    silver = _delta(lakehouse_root, "silver_train_delays")
    silver = silver.sort_values("snapshot_ts_utc", kind="stable")
    never = pd.Timestamp("1970-01-01", tz="UTC")
    last = _last_cancellations(lakehouse_root, silver)
    silver["cancelled_at"] = pd.to_datetime(
        [
            last.get(key, never)
            for key in zip(silver["trip_id"], silver["service_date"], strict=True)
        ],
        utc=True,
    )
    published = silver[
        silver["arrival_delay_seconds"].notna()
        & (silver["snapshot_ts_utc"] > silver["cancelled_at"])
    ].drop_duplicates(TRAIN_KEY, keep="last")
    frame = silver.drop_duplicates(TRAIN_KEY, keep="last").merge(
        published[
            [*TRAIN_KEY, "arrival_delay_seconds", "arrival_time_utc", "snapshot_ts_utc"]
        ],
        on=TRAIN_KEY,
        how="left",
        suffixes=("", "_p"),
    )
    counts = silver.groupby(TRAIN_KEY).size().rename("snapshot_count").reset_index()
    frame = frame.merge(counts, on=TRAIN_KEY)
    frame["is_stop_skipped"] = frame["stop_schedule_relationship"] == "SKIPPED"
    frame["is_cancelled"] = (frame["cancelled_at"] > frame["snapshot_ts_utc"]) | (
        frame["trip_schedule_relationship"] == "CANCELED"
    )
    gone = frame["is_stop_skipped"] | frame["is_cancelled"]
    delay = frame["arrival_delay_seconds_p"].astype(float).where(~gone)
    frame["latest_observed_delay_seconds"] = delay
    frame["delay_snapshot_ts_utc"] = frame["snapshot_ts_utc_p"].where(~gone)
    frame["latest_snapshot_ts_utc"] = frame["snapshot_ts_utc"]
    earlier = frame["arrival_time_utc_p"].where(~gone)
    arrival = frame["arrival_time_utc"]
    frame["arrival_time_utc"] = arrival.where(arrival.notna(), earlier)
    lead = frame["arrival_time_utc"] - frame["delay_snapshot_ts_utc"]
    frame["prediction_lead_minutes"] = lead.dt.total_seconds() / 60
    frame["event_ts_utc"] = (
        frame["arrival_time_utc"]
        .fillna(frame["delay_snapshot_ts_utc"])
        .fillna(frame["latest_snapshot_ts_utc"])
    )
    frame["is_delayed_gt_5min"] = [None if pd.isna(d) else d > 300 for d in delay]
    names = _route_names(bronze_root)
    frame["line_code"] = frame["route_id"].map(names)
    frame["service_group"] = [
        "NON_PASSENGER"
        if line in NOT_PASSENGER
        else ("SUBURBAN" if SUBURBAN.fullmatch(line) else "INTERCITY")
        for line in frame["line_code"]
    ]
    frame["is_in_on_time_rate"] = (
        delay.notna()
        & (frame["service_group"] != "NON_PASSENGER")
        & ~(frame["prediction_lead_minutes"] > 15)
    )
    _add_date_and_time(frame)

    versions: dict[str, list[tuple]] = {}
    for row in stations.sort_values("valid_from_utc").itertuples():
        versions.setdefault(row.stop_id, []).append(
            (row.valid_from_utc, row.station_sk)
        )
    keys = []
    for stop, time in zip(frame["stop_id"], frame["snapshot_ts_utc"], strict=True):
        started = [sk for start, sk in versions[stop] if start <= time]
        keys.append(started[-1] if started else versions[stop][0][1])
    frame["station_sk"] = keys
    helpers = {
        *("event_ts_sydney", "stop_schedule_relationship", "arrival_delay_seconds"),
        *("departure_delay_seconds", "departure_time_utc", "cancelled_at"),
        *("snapshot_ts_utc", "arrival_delay_seconds_p", "arrival_time_utc_p"),
        *("snapshot_ts_utc_p", "_source_system", "_ingestion_ts_utc", "_batch_id"),
        "_raw_payload_hash",
    }
    return frame.drop(columns=list(helpers))


def _hazards(lakehouse_root: Path) -> pd.DataFrame:
    audit = _delta(lakehouse_root, "audit_pipeline_runs")
    runs = audit[
        (audit["source_table"] == "raw_tfnsw_traffic_hazards")
        & (audit["ingestion_status"] != "FAILED")
    ]
    times = [
        pd.Timestamp(re.search(r"\d{8}T\d{6}Z", batch).group())
        for batch in runs["_batch_id"]
    ]
    captured = {time.floor("h") for time in times}
    rows = []
    silver = _delta(lakehouse_root, "silver_traffic_hazards")
    for hazard_id, updates in silver.groupby("hazard_id"):
        updates = updates.sort_values("last_updated_ts_utc")
        latest = updates.iloc[-1]
        created = updates["created_ts_utc"].min()
        seen = updates["_ingestion_ts_utc"].max()
        start = created
        if pd.isna(created) or created > seen:
            start = updates["last_updated_ts_utc"].min()
        end = seen.floor("h")
        hour = min(max(start, min(times)).floor("h"), end)
        distance, corridor = _nearest(latest["latitude"], latest["longitude"])
        while hour <= end:
            rows.append(
                {
                    "hazard_id": hazard_id,
                    "event_ts_utc": hour,
                    "corridor_code": corridor if distance <= 45 else OUTSIDE,
                    **latest[
                        ["main_category", "road_name", "suburb", "is_major"]
                    ].to_dict(),
                    **latest[["latitude", "longitude"]].to_dict(),
                    "created_ts_utc": created,
                    "last_seen_ts_utc": seen,
                    "is_first_hour": not pd.isna(created)
                    and created.floor("h") == hour,
                    "was_captured": hour in captured,
                }
            )
            hour += HOUR
    frame = pd.DataFrame(rows)
    _add_date_and_time(frame)
    return frame


def _view(
    trains: pd.DataFrame,
    stations: pd.DataFrame,
    weather: pd.DataFrame,
    dates: pd.DataFrame,
    times: pd.DataFrame,
) -> pd.DataFrame:
    """Weather is found by time range: event >= start and event < start + 1 hour."""
    usable = weather[~weather["is_forecast"] & weather["rain_mm"].notna()]
    values = ["temperature_c", "relative_humidity_pct", "wind_speed_kmh"]
    values += ["rain_mm", "rain_band", "rain_band_sort"]
    usable = usable[["corridor_code", "event_ts_utc", *values]]
    usable = usable.rename(columns={"event_ts_utc": "start"}).sort_values("start")
    frame = trains[trains["is_in_on_time_rate"]].merge(
        stations[["station_sk", "station_id", "stop_name", "corridor_code"]],
        on="station_sk",
    )
    frame = pd.merge_asof(
        frame.sort_values("event_ts_utc"),
        usable,
        left_on="event_ts_utc",
        right_on="start",
        by="corridor_code",
    )
    frame = frame[frame["event_ts_utc"] < frame["start"] + HOUR]
    frame = frame.merge(dates[["date_key", "is_working_day"]], on="date_key")
    bands = times[["time_key", "commute_band", "commute_band_sort"]]
    frame = frame.merge(bands, on="time_key").rename(
        columns={"start": "weather_hour_utc"}
    )
    unused = [
        *("event_ts_utc", "route_id", "latest_snapshot_ts_utc"),
        *("delay_snapshot_ts_utc", "arrival_time_utc", "is_stop_skipped"),
        *("is_cancelled", "is_in_on_time_rate", "snapshot_count"),
    ]
    return frame.drop(columns=unused)


if __name__ == "__main__":
    result = differences(Path(sys.argv[1]), Path(sys.argv[2]))
    print(result or "no differences")
    sys.exit(bool(result))
