"""Helpers for the Gold tests: static GTFS captures, builds and reading tables."""

from __future__ import annotations

import csv
import gzip
import io
import json
import shutil
from collections.abc import Mapping, Sequence
from datetime import datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from src.quality import contracts as c
from src.quality import gold_contracts as g
from tests import silver_support as s

GOLD_FIXTURE = s.REPO_ROOT / "tests" / "fixtures" / "gold"
GOLD_TABLE_NAMES = tuple(table.name for table in g.GOLD_TABLES)

# route_id -> (route_short_name, route_long_name)
ROUTES = {
    "T1_a": ("T1", "City to Emu Plains"),
    "T9_a": ("T9", "Hornsby to North Shore"),
    "CCN_a": ("CCN", "Central Coast"),
    "NR_a": ("", "Non Revenue"),
    "OOS_a": ("", "Out Of Service"),
}


def fixture_bronze(root: Path) -> Path:
    """Copy the real Silver fixture and the archived payload that belongs to it."""
    shutil.copytree(s.FIXTURE_BRONZE, root)
    shutil.copytree(GOLD_FIXTURE / "_raw_payloads", root / "_raw_payloads")
    return root


def build_gold(bronze: Path, lake: Path) -> dict[str, int]:
    from src.transform.gold_delta_writer import build_gold as function

    return function(bronze, lake)


def build(bronze: Path, lake: Path) -> dict[str, int]:
    """Build Silver, then Gold."""
    s.build_silver(bronze, lake)
    return build_gold(bronze, lake)


def sydney(text: str) -> datetime:
    """Sydney daylight saving time (UTC+11), as UTC."""
    return s.utc(text) - timedelta(hours=11)


def write_static(
    bronze: Path,
    captured: datetime,
    stops: Sequence[Mapping[str, Any]],
    routes: Mapping[str, tuple[str, str]] | None = None,
    *,
    payload: bool = True,
) -> str:
    """Write one static GTFS capture with its archived payload.

    Each stop holds changes to a valid stop, and must have a `stop_id`.
    """
    rows = [s.stop_row(None, captured) | {"stop_name": "Stop"} | stop for stop in stops]
    batch_id = s.write_batch(bronze, c.RAW_STATIC_STOPS, captured, rows)
    if payload:
        text = io.StringIO()
        table = csv.writer(text, quoting=csv.QUOTE_ALL)
        table.writerow(["route_id", "route_short_name", "route_long_name"])
        for route_id, names in (ROUTES if routes is None else routes).items():
            table.writerow([route_id, *names])
        content = json.dumps({"stops_txt": "", "routes_txt": text.getvalue()})
        path = payload_path(bronze, captured, batch_id)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(gzip.compress(content.encode("utf-8")))
    return batch_id


def payload_path(bronze: Path, captured: datetime, batch_id: str) -> Path:
    return (
        bronze
        / "_raw_payloads"
        / c.RAW_STATIC_STOPS
        / f"ingestion_date={captured:%Y-%m-%d}"
        / f"{c.RAW_STATIC_STOPS}_{batch_id}.stops_routes.json.gz"
    )


def write_trains(bronze: Path, rows: Sequence[Mapping[str, Any]]) -> None:
    """Write train rows, one Bronze batch for each snapshot time."""
    by_snapshot: dict[datetime, list[Mapping[str, Any]]] = {}
    for row in rows:
        by_snapshot.setdefault(row["snapshot_ts_utc"], []).append(row)
    for snapshot, batch in sorted(by_snapshot.items()):
        s.write_batch(bronze, c.RAW_TRAINS, snapshot + timedelta(seconds=5), batch)


def train(trip: str, snapshot: datetime, **changes: Any) -> dict[str, Any]:
    """A stop update; the arrival is 10 minutes after the snapshot by default."""
    row = s.train_row(
        snapshot,
        trip_id=trip,
        route_id="T1_a",
        arrival_time_utc=snapshot + timedelta(minutes=10),
    )
    return row | changes


def trip_message(trip: str, snapshot: datetime, relationship: str | None) -> dict:
    """A trip update without stops, for example a cancellation."""
    empty = dict.fromkeys(c.TRAIN_STOP_LEVEL_COLUMNS)
    return train(trip, snapshot) | empty | {"trip_schedule_relationship": relationship}


def read(lake: Path, table: str) -> list[dict[str, Any]]:
    import deltalake

    delta = deltalake.DeltaTable(lake / table)
    return delta.to_pyarrow_table(engine="datafusion").to_pylist()


def versions(lake: Path, tables: Sequence[str] = GOLD_TABLE_NAMES) -> dict[str, int]:
    """Delta version of every table that exists."""
    import deltalake

    return {
        table: deltalake.DeltaTable(lake / table).version()
        for table in tables
        if deltalake.DeltaTable.is_deltatable(str(lake / table))
    }


def open_tables(lake: Path, tables: Sequence[str]) -> duckdb.DuckDBPyConnection:
    """Copy Delta tables into an in-memory DuckDB database in UTC."""
    import deltalake

    con = duckdb.connect()
    con.execute(f"SET TimeZone='{c.SESSION_TIMEZONE}'")
    for table in tables:
        delta = deltalake.DeltaTable(lake / table)
        con.register("arrow_input", delta.to_pyarrow_table(engine="datafusion"))
        con.execute(f"CREATE TABLE {table} AS SELECT * FROM arrow_input")
        con.unregister("arrow_input")
    return con


def assert_same_gold(left: Path, right: Path) -> None:
    """Every Gold table has the same rows in both lakehouses."""
    a, b = (open_tables(lake, GOLD_TABLE_NAMES) for lake in (left, right))
    for table in GOLD_TABLE_NAMES:
        b.register("other", a.table(table).to_arrow_table())
        differences = b.execute(
            f"SELECT (SELECT COUNT(*) FROM (FROM other EXCEPT ALL FROM {table})), "
            f"(SELECT COUNT(*) FROM (FROM {table} EXCEPT ALL FROM other))"
        ).fetchone()
        b.unregister("other")
        assert differences == (0, 0), table
