"""Gold tables on real data, bad input, reruns and storage format.

The expected numbers of the real fixture were calculated twice, with SQL and with
pandas, before the pipeline existed.
"""

from __future__ import annotations

import json
import math
import re
import shutil
from collections import Counter
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import duckdb
import pyarrow as pa
import pytest

deltalake = pytest.importorskip("deltalake")
pytest.importorskip("dbt.version")

from src.quality import contracts as c  # noqa: E402
from src.quality import gold_contracts as g  # noqa: E402
from src.transform import gold_delta_writer as writer  # noqa: E402
from src.transform import silver_delta_writer  # noqa: E402
from src.transform.dbt_runner import run_dbt  # noqa: E402
from src.transform.delta_tables import arrow_schema  # noqa: E402
from tests import gold_support as gs  # noqa: E402
from tests import silver_support as s  # noqa: E402
from tests.gold_independent_check import differences  # noqa: E402

pytestmark = pytest.mark.transform

SILVER_TABLES = tuple(s.all_output_tables())


# --- Real fixture ------------------------------------------------------------


@pytest.fixture(scope="module")
def real(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Folder with `bronze`, `lake` and the row counts that were returned."""
    root = tmp_path_factory.mktemp("real")
    gs.fixture_bronze(root / "bronze")
    s.build_silver(root / "bronze", root / "lake")
    assert {path.name for path in (root / "lake").iterdir()} == set(SILVER_TABLES)
    counts = gs.build_gold(root / "bronze", root / "lake")
    assert counts == {
        g.DIM_DATE: 1461,
        g.DIM_TIME_HOUR: 48,
        g.DIM_CORRIDOR: 5,
        g.DIM_STATION: 1213,
        g.FACT_WEATHER: 384,
        g.FACT_TRAINS: 3126,
        g.FACT_HAZARDS: 809,
        g.VIEW_RAIN_DELAY: 202,
    }
    return root


@pytest.mark.parametrize("layer", ["silver", "gold"])
def test_joins_use_equal_keys(
    real: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, layer: str
) -> None:
    """A join on a range or a flag is fast here and takes minutes on real data.

    ASOF joins are fine: DuckDB sorts for them, except on tables as small as these.
    """
    module = {"silver": silver_delta_writer, "gold": writer}[layer]
    plans: dict[str, list[dict[str, Any]]] = {}

    def run_and_explain(database: Path, *args: Any, **kwargs: Any) -> None:
        run_dbt(database, *args, **kwargs)
        compiled = database.parent / "target" / "compiled"
        with duckdb.connect(str(database), read_only=True) as con:
            con.execute("SET asof_loop_join_threshold = 0")
            for path in compiled.rglob("*.sql"):
                sql = f"EXPLAIN (FORMAT json) {path.read_text('utf-8')}"
                [(_, plan)] = con.execute(sql).fetchall()
                plans[path.relative_to(compiled).as_posix()] = json.loads(plan)

    monkeypatch.setattr(module, "run_dbt", run_and_explain)
    shutil.copytree(real / "lake", tmp_path / "lake")
    getattr(module, f"build_{layer}")(real / "bronze", tmp_path / "lake")
    model = {"silver": "silver_train_delays", "gold": g.FACT_TRAINS}[layer]
    assert any(name.endswith(f"/{layer}/{model}.sql") for name in plans)
    assert [name for name, plan in plans.items() if any(map(_is_slow, plan))] == []


@pytest.mark.parametrize(
    ("join", "slow"),
    [
        ("JOIN b ON a.k = b.k", False),
        ("JOIN b ON a.k IS NOT DISTINCT FROM b.k", False),
        ("JOIN b ON (CASE WHEN a.t > 1 THEN a.k ELSE a.t END) = b.k", False),
        ("ASOF JOIN b ON a.k = b.k AND a.t >= b.t", False),
        ("JOIN (SELECT COUNT(*) AS n FROM b) AS b ON a.t <> b.n", False),
        ("JOIN (FROM b LIMIT 1) AS b ON a.t <> b.t", True),
        ("LEFT JOIN b ON a.k = b.k AND a.flag", True),
        ("JOIN b ON a.k = b.k AND a.t BETWEEN b.t AND b.t + 1", True),
        ("JOIN b ON a.k = b.k AND a.t <> b.t", True),
        ("JOIN b ON a.k = b.k AND a.t IS DISTINCT FROM b.t", True),
        ("JOIN b ON a.t > b.t", True),
        ("JOIN b ON a.t <> b.t", True),
    ],
)
def test_slow_joins_are_recognised(join: str, slow: bool) -> None:
    with duckdb.connect() as con:
        con.execute("SET asof_loop_join_threshold = 0")
        for name in ("a", "b"):
            con.execute(
                f"CREATE TABLE {name} AS SELECT range AS k, range AS t, true AS flag "
                "FROM range(9)"
            )
        sql = f"EXPLAIN (FORMAT json) SELECT * FROM a {join}"
        [(_, plan)] = con.execute(sql).fetchall()
    assert any(map(_is_slow, json.loads(plan))) is slow


def _is_slow(step: dict[str, Any]) -> bool:
    """Whether this step of a query plan, or one below it, joins on more than keys."""
    if step["name"] == "HASH_JOIN":
        conditions = step["extra_info"]["Conditions"]
        slow = any(
            re.search("[<>]|!=|IS DISTINCT", _without_brackets(condition))
            for condition in (
                [conditions] if isinstance(conditions, str) else conditions
            )
        )
    else:
        # A cross join is written on purpose: every station with the four corridors.
        slow = (
            step["name"].endswith("_JOIN")
            and step["name"] != "ASOF_JOIN"
            and not any(map(_is_one_row, step["children"]))
        )
    return slow or any(map(_is_slow, step["children"]))


def _is_one_row(step: dict[str, Any]) -> bool:
    """Totals: the dbt tests that compare row counts join one row with one row."""
    if step["name"] == "PROJECTION":
        return _is_one_row(step["children"][0])
    # DuckDB replaces COUNT(*) of a whole table by a constant.
    constant = step["extra_info"].get("Estimated Cardinality") == "1"
    return step["name"] == "UNGROUPED_AGGREGATE" or (
        step["name"] == "COLUMN_DATA_SCAN" and constant
    )


def _without_brackets(text: str) -> str:
    """Leave only the outer comparison: `(CASE WHEN (t > 1) ...) = k` has no `>`."""
    while (shorter := re.sub(r"\([^()]*\)", "", text)) != text:
        text = shorter
    return text


def test_real_trains(real: Path) -> None:
    trains = gs.read(real / "lake", g.FACT_TRAINS)
    assert sum(t["latest_observed_delay_seconds"] is not None for t in trains) == 2285
    assert sum(t["service_group"] == "NON_PASSENGER" for t in trains) == 109
    assert sum(t["is_stop_skipped"] for t in trains) == 1
    assert sum(t["is_cancelled"] for t in trains) == 0
    assert sum(t["is_in_on_time_rate"] for t in trains) == 2029
    stations = {r["station_sk"]: r for r in gs.read(real / "lake", g.DIM_STATION)}
    corridors = Counter(stations[t["station_sk"]]["corridor_code"] for t in trains)
    assert corridors == {
        "SYD_CBD": 910,
        "SYD_PARRAMATTA": 757,
        "SYD_HORNSBY": 234,
        "SYD_CAMPBELLTOWN": 225,
        c.OUTSIDE_CORRIDOR_CODE: 1000,
    }
    # Every snapshot is older than the only station capture.
    assert all(
        t["latest_snapshot_ts_utc"] < stations[t["station_sk"]]["valid_from_utc"]
        for t in trains
    )


def test_real_weather_hazards_and_view(real: Path) -> None:
    weather = gs.read(real / "lake", g.FACT_WEATHER)
    assert sum(w["is_forecast"] for w in weather) == 48
    assert sum(w["rain_mm"] is None for w in weather) == 4
    hazards = gs.read(real / "lake", g.FACT_HAZARDS)
    assert len({h["hazard_id"] for h in hazards}) == 16
    assert sum(h["was_captured"] for h in hazards) == 25
    view = gs.read(real / "lake", g.VIEW_RAIN_DELAY)
    assert sum(v["rain_mm"] > 0 for v in view) == 8


def test_real_station_corridors(real: Path) -> None:
    """ADR-002 section 2.2: numbers of stations, and stations close to a limit."""
    stations = gs.read(real / "lake", g.DIM_STATION)
    assert all(r["is_current"] for r in stations)
    by_corridor = {(r["station_id"], r["corridor_code"]) for r in stations}
    assert Counter(corridor for _, corridor in by_corridor) == {
        "SYD_CBD": 62,
        "SYD_PARRAMATTA": 63,
        "SYD_HORNSBY": 20,
        "SYD_CAMPBELLTOWN": 15,
        c.OUTSIDE_CORRIDOR_CODE: 217,
    }
    expected = {
        "Central": "SYD_CBD",
        "Strathfield": "SYD_CBD",
        "Penrith": "SYD_PARRAMATTA",
        "Richmond": "SYD_PARRAMATTA",
        "Wollongong": c.OUTSIDE_CORRIDOR_CODE,
        "Gosford": c.OUTSIDE_CORRIDOR_CODE,
        "Springwood": c.OUTSIDE_CORRIDOR_CODE,
    }
    for name, corridor in expected.items():
        found = {
            r["corridor_code"]
            for r in stations
            if r["stop_name"].startswith(f"{name} Station")
        }
        assert found == {corridor}, name


def test_independent_calculation_agrees(real: Path) -> None:
    assert differences(real / "bronze", real / "lake") == {}


def test_schemas_and_protocol(real: Path) -> None:
    for table in g.GOLD_TABLES:
        delta = deltalake.DeltaTable(real / "lake" / table.name)
        assert delta.protocol().min_reader_version == c.DELTA_READER_VERSION
        assert delta.protocol().min_writer_version == c.DELTA_WRITER_VERSION
        assert "timestamp_ntz" not in delta.schema().to_json()
        # Names, order, types and which columns allow NULL.
        assert pa.schema(delta.schema().to_arrow()) == arrow_schema(table.columns)


def test_corridor_dimension(real: Path) -> None:
    corridors = gs.read(real / "lake", g.DIM_CORRIDOR)
    assert sorted(
        (r["corridor_sort"], r["corridor_code"], r["corridor_name"]) for r in corridors
    ) == [
        (1, "SYD_CBD", "Sydney CBD"),
        (2, "SYD_PARRAMATTA", "Parramatta"),
        (3, "SYD_HORNSBY", "Hornsby"),
        (4, "SYD_CAMPBELLTOWN", "Campbelltown"),
        (5, c.OUTSIDE_CORRIDOR_CODE, "Outside the corridors"),
    ]


def test_dates(real: Path) -> None:
    dates = {r["calendar_date"]: r for r in gs.read(real / "lake", g.DIM_DATE)}
    assert min(dates) == g.FIRST_DATE and max(dates) == g.LAST_DATE
    assert date(2024, 2, 29) in dates
    assert {
        day: r["public_holiday_name"]
        for day, r in dates.items()
        if r["is_nsw_public_holiday"]
    } == g.NSW_PUBLIC_HOLIDAYS
    assert date(2026, 8, 3) not in g.NSW_PUBLIC_HOLIDAYS  # Bank Holiday
    columns = ("financial_year", "financial_quarter", "season", "is_working_day")
    assert {day: tuple(dates[day][x] for x in columns) for day in EXPECTED_DATES} == (
        EXPECTED_DATES
    )
    assert {(r["season"], r["season_sort"]) for r in dates.values()} == {
        ("Summer", 1),
        ("Autumn", 2),
        ("Winter", 3),
        ("Spring", 4),
    }
    thursday = dates[date(2026, 12, 24)]
    assert (thursday["day_of_week_number"], thursday["day_name"]) == (4, "Thursday")
    assert (thursday["month_name"], thursday["date_key"]) == ("December", 20261224)
    assert dates[date(2026, 12, 27)]["day_of_week_number"] == 7


EXPECTED_DATES = {
    date(2026, 6, 30): ("FY2026", 4, "Winter", True),
    date(2026, 7, 1): ("FY2027", 1, "Winter", True),
    date(2026, 10, 1): ("FY2027", 2, "Spring", True),
    date(2026, 12, 24): ("FY2027", 2, "Summer", True),
    date(2026, 12, 25): ("FY2027", 2, "Summer", False),  # holiday
    date(2026, 12, 27): ("FY2027", 2, "Summer", False),  # Sunday
    date(2027, 3, 1): ("FY2027", 3, "Autumn", True),
    date(2026, 4, 27): ("FY2026", 4, "Autumn", False),  # additional holiday
}


def test_holiday_list() -> None:
    """A mistyped date would change a weekday or the number per year."""
    holidays = g.NSW_PUBLIC_HOLIDAYS
    assert len(holidays) == 47
    assert Counter(day.year for day in holidays) == {
        2023: 3,
        2024: 11,
        2025: 11,
        2026: 13,
        2027: 9,
    }
    weekdays = {
        "Good Friday": 5,
        "Easter Saturday": 6,
        "Easter Sunday": 7,
        "Easter Monday": 1,
        "King's Birthday": 1,
        "Labour Day": 1,
    }
    for day, name in holidays.items():
        if name in weekdays:
            assert day.isoweekday() == weekdays[name], day


# --- Bad input ---------------------------------------------------------------

CAPTURED = s.utc("2026-12-18T01:00")
SEEN = s.utc("2026-12-19T01:10")


def _small_bronze(bronze: Path) -> None:
    gs.write_static(bronze, CAPTURED, [{"stop_id": "S1"}])
    gs.write_trains(bronze, [gs.train("trip", SEEN, stop_id="S1")])
    hours = [s.utc("2026-12-19T01:00"), s.utc("2026-12-19T02:00")]
    s.write_batch(
        bronze,
        c.RAW_WEATHER,
        SEEN + timedelta(hours=12),
        [s.weather_row(hour) for hour in hours],
    )
    s.write_batch(bronze, c.RAW_HAZARDS, SEEN, [s.hazard_row(hours[0])])


@pytest.fixture(scope="module")
def small(tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("small")
    _small_bronze(root / "bronze")
    counts = gs.build(root / "bronze", root / "lake")
    assert counts[g.VIEW_RAIN_DELAY] == 1
    return root


def _change_silver(lake: Path, table: str, sql: str) -> None:
    """Replace a Silver table by the result of a query on it."""
    con = gs.open_tables(lake, [table])
    rows = con.execute(sql.format(table)).to_arrow_table()
    columns = s.all_output_tables()[table]
    deltalake.write_deltalake(
        lake / table, rows.cast(arrow_schema(columns)), mode="overwrite"
    )


def _static_files(bronze: Path) -> list[Path]:
    return [path for path in bronze.rglob("*static_stops*") if path.is_file()]


def _remove_payload(bronze: Path, lake: Path) -> None:
    next(path for path in _static_files(bronze) if path.suffix == ".gz").unlink()


def _remove_static(bronze: Path, lake: Path) -> None:
    for path in _static_files(bronze):
        path.unlink()


def _replace_used_capture(bronze: Path, lake: Path) -> None:
    _remove_static(bronze, lake)
    gs.write_static(bronze, CAPTURED + timedelta(days=1), [{"stop_id": "S1"}])


def _later_capture(stops: list[dict], routes: dict | None = None) -> Callable:
    def change(bronze: Path, lake: Path) -> None:
        gs.write_static(bronze, CAPTURED + timedelta(days=1), stops, routes)

    return change


def _silver(table: str, sql: str) -> Callable:
    return lambda bronze, lake: _change_silver(lake, table, sql)


BAD_INPUT = {
    "no payload": (_remove_payload, "payload"),
    "no static capture": (_remove_static, "static GTFS"),
    "used capture is gone": (_replace_used_capture, "capture"),
    "capture without lines": (
        _later_capture([{"stop_id": "S1", "route_lines": None}]),
        "route_lines",
    ),
    "station without position": (
        _later_capture(
            [{"stop_id": "S1"}, {"stop_id": "S2", "latitude": None, "longitude": None}]
        ),
        "position",
    ),
    "station position is not a number": (
        _later_capture([{"stop_id": "S1"}, {"stop_id": "S2", "latitude": math.nan}]),
        "position",
    ),
    "route without a name": (
        _later_capture([{"stop_id": "S1"}], {"T1_a": (" ", "")}),
        "route",
    ),
    "hazards without their capture": (
        _silver(
            c.AUDIT_PIPELINE_RUNS,
            f"SELECT * FROM {{}} WHERE source_table <> '{c.RAW_HAZARDS}'",
        ),
        "audit_pipeline_runs",
    ),
    "unknown route": (
        _silver(c.SILVER_TRAINS, "SELECT * REPLACE ('X' AS route_id) FROM {}"),
        "route",
    ),
    "no route": (
        _silver(c.SILVER_TRAINS, "SELECT * REPLACE (NULL AS route_id) FROM {}"),
        "route",
    ),
    "date after dim_date": (
        _silver(
            c.SILVER_WEATHER,
            "SELECT * REPLACE (event_ts_utc + INTERVAL 1 YEAR AS event_ts_utc) FROM {}",
        ),
        "dim_date",
    ),
    **{
        f"{table} became empty": (
            _silver(table, "SELECT * FROM {} WHERE false"),
            "empty",
        )
        for table in (c.SILVER_WEATHER, c.SILVER_TRAINS, c.SILVER_HAZARDS)
    },
}


@pytest.mark.parametrize("case", BAD_INPUT)
def test_bad_input_raises_before_any_write(
    small: Path, tmp_path: Path, case: str
) -> None:
    change, message = BAD_INPUT[case]
    for folder in ("bronze", "lake"):
        shutil.copytree(small / folder, tmp_path / folder)
    change(tmp_path / "bronze", tmp_path / "lake")
    before = gs.versions(tmp_path / "lake")
    assert len(before) == len(g.GOLD_TABLES)
    with pytest.raises(ValueError, match=message):
        gs.build_gold(tmp_path / "bronze", tmp_path / "lake")
    assert gs.versions(tmp_path / "lake") == before


def test_missing_silver_raises(small: Path, tmp_path: Path) -> None:
    with pytest.raises(ValueError, match="build Silver first"):
        gs.build_gold(small / "bronze", tmp_path / "lake")
    assert not (tmp_path / "lake").exists()


def _stop_twice(bronze: Path, lake: Path) -> None:
    """Without a test, the stop would get two current versions."""
    twice = [{"stop_id": "S1"}, {"stop_id": "S1", "stop_name": "Other"}]
    gs.write_static(bronze, CAPTURED + timedelta(days=1), twice)


@pytest.mark.parametrize(
    "change",
    [
        _stop_twice,
        # The snapshot is inside dim_date, but the arrival time is not.
        _silver(
            c.SILVER_TRAINS,
            "SELECT * REPLACE (arrival_time_utc + INTERVAL 1 YEAR AS arrival_time_utc)"
            " FROM {}",
        ),
        _silver(c.SILVER_WEATHER, "SELECT * REPLACE ('X' AS corridor_code) FROM {}"),
    ],
    ids=["stop twice in one capture", "arrival after dim_date", "unknown corridor"],
)
def test_failed_dbt_test_raises_before_any_write(
    small: Path, tmp_path: Path, change: Callable
) -> None:
    for folder in ("bronze", "lake"):
        shutil.copytree(small / folder, tmp_path / folder)
    change(tmp_path / "bronze", tmp_path / "lake")
    before = gs.versions(tmp_path / "lake")
    with pytest.raises(RuntimeError, match=r"^dbt build failed"):
        gs.build_gold(tmp_path / "bronze", tmp_path / "lake")
    assert gs.versions(tmp_path / "lake") == before


def test_null_in_required_column_raises_before_any_write(
    small: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    shutil.copytree(small / "lake", tmp_path / "lake")
    before = gs.versions(tmp_path / "lake")
    run_dbt = writer.run_dbt

    def run_and_damage(database: Path, *args: object, **kwargs: object) -> None:
        run_dbt(database, *args, **kwargs)
        with duckdb.connect(str(database)) as con:
            con.execute(f"UPDATE {g.VIEW_RAIN_DELAY} SET rain_band = NULL")

    monkeypatch.setattr(writer, "run_dbt", run_and_damage)
    with pytest.raises(RuntimeError, match="NULL in required columns"):
        gs.build_gold(small / "bronze", tmp_path / "lake")
    assert gs.versions(tmp_path / "lake") == before


def test_unreadable_delta_protocol_raises(small: Path, tmp_path: Path) -> None:
    lake = tmp_path / "lake"
    for table in SILVER_TABLES:
        shutil.copytree(small / "lake" / table, lake / table)
    deltalake.DeltaTable.create(
        lake / g.DIM_DATE,
        schema=arrow_schema(g.DIM_DATE_COLUMNS),
        configuration={"delta.enableDeletionVectors": "true"},
    )
    with pytest.raises(RuntimeError, match="reader version 3"):
        gs.build_gold(small / "bronze", lake)
    assert list(gs.versions(lake)) == [g.DIM_DATE]


def test_stored_table_with_other_columns_raises(small: Path, tmp_path: Path) -> None:
    """MERGE would leave out a new column without an error."""
    shutil.copytree(small / "bronze", tmp_path / "bronze")
    lake = tmp_path / "lake"
    shutil.copytree(small / "lake", lake)
    for table in (g.DIM_STATION, g.VIEW_RAIN_DELAY):
        rows = gs.open_tables(lake, [table]).table(table).to_arrow_table()
        shutil.rmtree(lake / table)
        deltalake.write_deltalake(lake / table, rows.drop_columns(["stop_name"]))
    before = gs.versions(lake)
    with pytest.raises(RuntimeError, match=f"{g.DIM_STATION}, {g.VIEW_RAIN_DELAY}"):
        gs.build_gold(tmp_path / "bronze", lake)
    # Lost history is reported first: without the old table nobody would notice it.
    _replace_used_capture(tmp_path / "bronze", lake)
    with pytest.raises(ValueError, match="capture that is not in Bronze"):
        gs.build_gold(tmp_path / "bronze", lake)
    assert gs.versions(lake) == before


# --- Empty sources, corrections and interrupted runs -------------------------


def test_empty_sources_give_empty_tables(tmp_path: Path) -> None:
    gs.write_static(tmp_path / "bronze", CAPTURED, [{"stop_id": "S1"}])
    counts = gs.build(tmp_path / "bronze", tmp_path / "lake")
    assert counts == {
        g.DIM_DATE: 1461,
        g.DIM_TIME_HOUR: 48,
        g.DIM_CORRIDOR: 5,
        g.DIM_STATION: 1,
        g.FACT_WEATHER: 0,
        g.FACT_TRAINS: 0,
        g.FACT_HAZARDS: 0,
        g.VIEW_RAIN_DELAY: 0,
    }
    for table in g.GOLD_TABLES:
        schema = deltalake.DeltaTable(tmp_path / "lake" / table.name).schema()
        assert [f.name for f in schema.fields] == [x.name for x in table.columns]
    # The sources arrive later.
    _small_bronze(tmp_path / "bronze")
    assert gs.build(tmp_path / "bronze", tmp_path / "lake")[g.VIEW_RAIN_DELAY] == 1


def test_trip_removed_from_silver_leaves_gold(small: Path, tmp_path: Path) -> None:
    for folder in ("bronze", "lake"):
        shutil.copytree(small / folder, tmp_path / folder)
    _change_silver(
        tmp_path / "lake",
        c.SILVER_TRAINS,
        "SELECT * REPLACE ('corrected' AS trip_id) FROM {}",
    )
    gs.build_gold(tmp_path / "bronze", tmp_path / "lake")
    for table in (g.FACT_TRAINS, g.VIEW_RAIN_DELAY):
        trips = [row["trip_id"] for row in gs.read(tmp_path / "lake", table)]
        assert trips == ["corrected"]


def test_next_run_repairs_an_interrupted_run(
    small: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = tmp_path / "lake"
    for table in SILVER_TABLES:
        shutil.copytree(small / "lake" / table, lake / table)
    write_table = writer._write_table

    def fail_at_trains(con: object, root: Path, table: g.GoldTable) -> int:
        if table.name == g.FACT_TRAINS:
            raise OSError("disk full")
        return write_table(con, root, table)

    with monkeypatch.context() as patch:
        patch.setattr(writer, "_write_table", fail_at_trains)
        with pytest.raises(OSError, match="disk full"):
            gs.build_gold(small / "bronze", lake)
    assert gs.read(lake, g.FACT_TRAINS) == []
    gs.build_gold(small / "bronze", lake)
    gs.assert_same_gold(small / "lake", lake)


def test_stored_rows_are_checked(
    small: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    lake = tmp_path / "lake"
    for table in SILVER_TABLES:
        shutil.copytree(small / "lake" / table, lake / table)
    monkeypatch.setattr(writer, "_merge", lambda *_: None)
    with pytest.raises(RuntimeError, match="dim_date"):
        gs.build_gold(small / "bronze", lake)
