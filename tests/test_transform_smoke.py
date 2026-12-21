"""Reproducible ADR-003 transformation stack smoke & guardrail regression tests.

Covers the Phase 2 dbt-duckdb + deltalake contract and cross-model review R2
guardrails (MF-1, MF-2 Option A, MF-3, SF-1, SF-2, SF-4, N-2):
- dbt build with pinned `TimeZone: UTC` and per-batch reconciliation (SF-1, SF-2)
- deltalake double MERGE idempotency with zero deprecation warnings (SF-4, N-2)
- NULL-key quarantine replay via atomic per-batch replace (MF-1)
- Direct Lake protocol guardrail rejecting naive TIMESTAMP / timestamp_ntz (MF-3)
- DST-boundary UTC session invariance across host timezones (SF-1)
- Deterministic window-function SCD2 rebuild over multi-capture static stops (MF-2)

Marked `@pytest.mark.transform` and guarded with `pytest.importorskip` so lean
ingestion environments (`requirements.txt` only) remain unaffected.
"""

from __future__ import annotations

import datetime as dt
import shutil
import subprocess
import sys
import warnings
from pathlib import Path

import duckdb
import pyarrow as pa
import pytest

deltalake = pytest.importorskip("deltalake")

pytestmark = pytest.mark.transform


def _find_dbt_executable() -> str:
    """Locate the dbt CLI inside the active Python environment (or PATH)."""
    env_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        exe = env_dir / candidate
        if exe.exists():
            return str(exe)
    found = shutil.which("dbt")
    if found:
        return found
    pytest.skip("dbt CLI not installed in current environment")


def test_dbt_build_utc_session_and_per_batch_reconciliation(tmp_path: Path) -> None:
    """SF-1 & SF-2: dbt build pins TimeZone=UTC and reconciles per _batch_id."""
    dbt_exe = _find_dbt_executable()
    bronze_dir = tmp_path / "bronze"
    bronze_dir.mkdir()
    proj_dir = tmp_path / "dbt_smoke"
    (proj_dir / "models" / "staging").mkdir(parents=True)
    (proj_dir / "models" / "silver").mkdir(parents=True)
    (proj_dir / "tests").mkdir(parents=True)

    # Two batches: B2 re-delivers one key from B1 (like Open-Meteo past_days=2)
    # and introduces one out-of-bounds temperature row to quarantine.
    parquet_path = (bronze_dir / "weather.parquet").as_posix()
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")
    con.execute(
        f"""
        COPY (
            SELECT * FROM (VALUES
                ('B1', 'SYD_CBD', TIMESTAMPTZ '2026-12-20 20:00:00+00',
                 CAST(22.5 AS DOUBLE), TIMESTAMPTZ '2026-12-20 21:00:00+00'),
                ('B1', 'SYD_PARRAMATTA', TIMESTAMPTZ '2026-12-20 20:00:00+00',
                 CAST(24.0 AS DOUBLE), TIMESTAMPTZ '2026-12-20 21:00:00+00'),
                ('B2', 'SYD_CBD', TIMESTAMPTZ '2026-12-20 20:00:00+00',
                 CAST(22.8 AS DOUBLE), TIMESTAMPTZ '2026-12-21 05:00:00+00'),
                ('B2', 'SYD_CBD', TIMESTAMPTZ '2026-12-20 21:00:00+00',
                 CAST(99.0 AS DOUBLE), TIMESTAMPTZ '2026-12-21 05:00:00+00')
            ) AS v(
                _batch_id, corridor_code, event_ts_utc,
                temperature_2m, _ingestion_ts_utc
            )
        ) TO '{parquet_path}' (FORMAT PARQUET)
        """
    )

    db_path = (proj_dir / "smoke.duckdb").as_posix()
    (proj_dir / "dbt_project.yml").write_text(
        "name: smoke_medallion\n"
        "version: '1.0.0'\n"
        "profile: smoke_profile\n"
        "model-paths: ['models']\n"
        "test-paths: ['tests']\n",
        encoding="utf-8",
    )
    (proj_dir / "profiles.yml").write_text(
        "smoke_profile:\n"
        "  target: dev\n"
        "  outputs:\n"
        "    dev:\n"
        "      type: duckdb\n"
        f"      path: '{db_path}'\n"
        "      settings:\n"
        "        TimeZone: UTC\n",
        encoding="utf-8",
    )
    (proj_dir / "models" / "staging" / "stg_weather.sql").write_text(
        "{{ config(materialized='view') }}\n"
        "WITH raw AS (\n"
        "    SELECT *, current_setting('TimeZone') AS _session_tz\n"
        f"    FROM read_parquet('{parquet_path}')\n"
        "),\n"
        "dedup AS (\n"
        "    SELECT *,\n"
        "           ROW_NUMBER() OVER (\n"
        "               PARTITION BY _batch_id, corridor_code, event_ts_utc\n"
        "               ORDER BY _ingestion_ts_utc DESC\n"
        "           ) AS _in_batch_rn\n"
        "    FROM raw\n"
        ")\n"
        "SELECT\n"
        "    _batch_id,\n"
        "    corridor_code,\n"
        "    event_ts_utc,\n"
        "    temperature_2m,\n"
        "    _ingestion_ts_utc,\n"
        "    _session_tz,\n"
        "    CASE\n"
        "        WHEN corridor_code IS NULL OR event_ts_utc IS NULL\n"
        "            THEN 'WEATHER_NULL_KEY'\n"
        "        WHEN temperature_2m < -15.0 OR temperature_2m > 55.0\n"
        "            THEN 'TEMP_OUT_OF_BOUNDS'\n"
        "        WHEN _in_batch_rn > 1\n"
        "            THEN 'WEATHER_DUPLICATE_IN_BATCH'\n"
        "        ELSE NULL\n"
        "    END AS rule_failed\n"
        "FROM dedup\n",
        encoding="utf-8",
    )
    (proj_dir / "models" / "silver" / "silver_weather.sql").write_text(
        "{{ config(materialized='table') }}\n"
        "SELECT * EXCLUDE (rn, rule_failed) FROM (\n"
        "    SELECT *,\n"
        "           ROW_NUMBER() OVER (\n"
        "               PARTITION BY corridor_code, event_ts_utc\n"
        "               ORDER BY _ingestion_ts_utc DESC\n"
        "           ) AS rn\n"
        "    FROM {{ ref('stg_weather') }}\n"
        "    WHERE rule_failed IS NULL\n"
        ") WHERE rn = 1\n",
        encoding="utf-8",
    )
    (proj_dir / "models" / "silver" / "silver_quarantine.sql").write_text(
        "{{ config(materialized='table') }}\n"
        "SELECT _batch_id, corridor_code, event_ts_utc, temperature_2m, rule_failed\n"
        "FROM {{ ref('stg_weather') }}\n"
        "WHERE rule_failed IS NOT NULL\n",
        encoding="utf-8",
    )
    # Per-batch reconciliation (Bronze parquet vs staging accepted + quarantine)
    # + distinct accepted keys == silver rows + UTC session check
    (proj_dir / "tests" / "assert_reconcile_per_batch.sql").write_text(
        "WITH bronze_batch AS (\n"
        "    SELECT _batch_id, COUNT(*) AS bronze_rows\n"
        f"    FROM read_parquet('{parquet_path}')\n"
        "    GROUP BY _batch_id\n"
        "),\n"
        "accepted_batch AS (\n"
        "    SELECT _batch_id, COUNT(*) AS offered_to_merge\n"
        "    FROM {{ ref('stg_weather') }}\n"
        "    WHERE rule_failed IS NULL\n"
        "    GROUP BY _batch_id\n"
        "),\n"
        "quarantined_batch AS (\n"
        "    SELECT _batch_id, COUNT(*) AS quarantined\n"
        "    FROM {{ ref('silver_quarantine') }}\n"
        "    GROUP BY _batch_id\n"
        "),\n"
        "per_batch AS (\n"
        "    SELECT\n"
        "        COALESCE(b._batch_id, a._batch_id, q._batch_id) AS _batch_id,\n"
        "        COALESCE(b.bronze_rows, 0) AS bronze_rows,\n"
        "        COALESCE(a.offered_to_merge, 0) AS offered_to_merge,\n"
        "        COALESCE(q.quarantined, 0) AS quarantined\n"
        "    FROM bronze_batch b\n"
        "    FULL OUTER JOIN accepted_batch a\n"
        "        ON b._batch_id = a._batch_id\n"
        "    FULL OUTER JOIN quarantined_batch q\n"
        "        ON COALESCE(b._batch_id, a._batch_id) = q._batch_id\n"
        "),\n"
        "silver_check AS (\n"
        "    SELECT\n"
        "        (SELECT COUNT(DISTINCT (corridor_code, event_ts_utc))\n"
        "         FROM {{ ref('stg_weather') }}\n"
        "         WHERE rule_failed IS NULL) AS distinct_accepted,\n"
        "        (SELECT COUNT(*) FROM {{ ref('silver_weather') }}) AS silver_rows\n"
        "),\n"
        "tz_check AS (\n"
        "    SELECT COUNT(*) AS non_utc_rows\n"
        "    FROM {{ ref('stg_weather') }}\n"
        "    WHERE _session_tz <> 'UTC'\n"
        ")\n"
        "SELECT 'batch_mismatch' AS failure FROM per_batch\n"
        "WHERE bronze_rows <> offered_to_merge + quarantined\n"
        "UNION ALL\n"
        "SELECT 'silver_key_mismatch' AS failure FROM silver_check\n"
        "WHERE distinct_accepted <> silver_rows\n"
        "UNION ALL\n"
        "SELECT 'session_not_utc' AS failure FROM tz_check\n"
        "WHERE non_utc_rows > 0\n",
        encoding="utf-8",
    )

    result = subprocess.run(
        [dbt_exe, "build", "--profiles-dir", "."],
        cwd=proj_dir,
        capture_output=True,
        text=True,
        check=False,
    )
    msg = f"dbt build failed:\n{result.stdout}\n{result.stderr}"
    assert result.returncode == 0, msg

    check_con = duckdb.connect(db_path, read_only=True)
    # 4 Bronze rows across 2 batches (1 cross-batch repeat, 1 quarantined)
    silver_n = check_con.execute("SELECT COUNT(*) FROM silver_weather").fetchone()
    quarantine_n = check_con.execute(
        "SELECT COUNT(*) FROM silver_quarantine"
    ).fetchone()
    assert silver_n == (2,)
    assert quarantine_n == (1,)
    # Latest B2 revision (22.8) won over B1 (22.5) for SYD_CBD
    cbd_temp = check_con.execute(
        "SELECT temperature_2m FROM silver_weather WHERE corridor_code = 'SYD_CBD'"
    ).fetchone()[0]
    assert cbd_temp == pytest.approx(22.8)
    check_con.close()


def test_deltalake_idempotent_merge_and_zero_deprecations(tmp_path: Path) -> None:
    """SF-4 & N-2: Double MERGE is idempotent with zero deprecation warnings."""
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")

    with warnings.catch_warnings(record=True) as caught:
        warnings.simplefilter("always")
        batch = con.execute(
            """
            SELECT * FROM (VALUES
                ('SYD_CBD', TIMESTAMPTZ '2026-12-20 20:00:00+00',
                 CAST(22.5 AS DOUBLE)),
                ('SYD_PARRAMATTA', TIMESTAMPTZ '2026-12-20 20:00:00+00',
                 CAST(24.5 AS DOUBLE))
            ) AS v(corridor_code, event_ts_utc, temperature_2m)
            """
        ).to_arrow_table()
    dep_warnings = [w for w in caught if issubclass(w.category, DeprecationWarning)]
    assert dep_warnings == [], f"Unexpected DuckDB warnings: {dep_warnings}"

    delta_path = str(tmp_path / "silver_weather_delta")
    deltalake.write_deltalake(delta_path, batch.slice(0, 0))
    dt_tbl = deltalake.DeltaTable(delta_path)

    for expected_version in (1, 2):
        (
            dt_tbl.merge(
                batch,
                predicate=(
                    "t.corridor_code = s.corridor_code "
                    "AND t.event_ts_utc = s.event_ts_utc"
                ),
                source_alias="s",
                target_alias="t",
            )
            .when_matched_update_all()
            .when_not_matched_insert_all()
            .execute()
        )
        dt_tbl = deltalake.DeltaTable(delta_path)
        assert dt_tbl.version() == expected_version

        with warnings.catch_warnings(record=True) as read_caught:
            warnings.simplefilter("always")
            arrow_tbl = dt_tbl.to_pyarrow_table(engine="datafusion")
        read_dep = [
            w for w in read_caught if issubclass(w.category, DeprecationWarning)
        ]
        assert read_dep == [], f"Unexpected deltalake warnings: {read_dep}"
        assert arrow_tbl.num_rows == 2

        # Post-MERGE uniqueness assertion (N-2)
        con.register("delta_view", arrow_tbl)
        dup_count = con.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT corridor_code, event_ts_utc
                FROM delta_view
                GROUP BY corridor_code, event_ts_utc
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
        assert dup_count == 0


def test_quarantine_null_key_batch_replay_is_idempotent(tmp_path: Path) -> None:
    """MF-1: Atomic per-batch replace handles NULL keys across repeated replays."""
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")

    batch_b1 = con.execute(
        """
        SELECT * FROM (VALUES
            ('raw_tfnsw_train_trip_updates', 'B1', 'T001',
             CAST(NULL AS VARCHAR), 'TRAIN_NULL_KEY'),
            ('raw_tfnsw_train_trip_updates', 'B1', 'T002',
             '2000101', 'DELAY_OUT_OF_BOUNDS')
        ) AS v(source_table, _batch_id, trip_id, stop_id, rule_failed)
        """
    ).to_arrow_table()
    batch_b2 = con.execute(
        """
        SELECT * FROM (VALUES
            ('raw_tfnsw_train_trip_updates', 'B2', 'T003',
             CAST(NULL AS VARCHAR), 'TRAIN_NULL_KEY')
        ) AS v(source_table, _batch_id, trip_id, stop_id, rule_failed)
        """
    ).to_arrow_table()

    q_path = str(tmp_path / "silver_quarantine_delta")
    pred_b1 = (
        "source_table = 'raw_tfnsw_train_trip_updates' AND _batch_id = 'B1'"
    )
    pred_b2 = (
        "source_table = 'raw_tfnsw_train_trip_updates' AND _batch_id = 'B2'"
    )

    # Seed empty Delta table with schema, then write B2 once
    deltalake.write_deltalake(q_path, batch_b1.slice(0, 0))
    deltalake.write_deltalake(q_path, batch_b2, mode="overwrite", predicate=pred_b2)

    # Replay B1 (containing NULL stop_id) 3 times — count must stay 3 (2 B1 + 1 B2)
    for _ in range(3):
        deltalake.write_deltalake(
            q_path, batch_b1, mode="overwrite", predicate=pred_b1
        )
        tbl = deltalake.DeltaTable(q_path).to_pyarrow_table(engine="datafusion")
        assert tbl.num_rows == 3

    con.register(
        "q_tbl",
        deltalake.DeltaTable(q_path).to_pyarrow_table(engine="datafusion"),
    )
    counts = dict(
        con.execute(
            "SELECT _batch_id, COUNT(*) FROM q_tbl "
            "GROUP BY _batch_id ORDER BY _batch_id"
        ).fetchall()
    )
    assert counts == {"B1": 2, "B2": 1}


def test_delta_direct_lake_protocol_rejects_naive_timestamp(tmp_path: Path) -> None:
    """MF-3: TIMESTAMPTZ stays reader 1 / writer 2; naive TIMESTAMP bumps to NTZ."""
    con = duckdb.connect()
    con.execute("SET TimeZone='UTC'")

    safe_tbl = con.execute(
        """
        SELECT
            1 AS k,
            TIMESTAMPTZ '2026-12-21 05:00:00+00' AS event_ts_utc,
            '2026-12-21T16:00:00+11:00' AS event_ts_sydney,
            DATE '2026-12-21' AS date_key
        """
    ).to_arrow_table()
    safe_path = str(tmp_path / "direct_lake_safe")
    deltalake.write_deltalake(safe_path, safe_tbl)
    safe_dt = deltalake.DeltaTable(safe_path)
    safe_proto = safe_dt.protocol()
    assert safe_proto.min_reader_version == 1
    assert safe_proto.min_writer_version == 2
    assert all("timestamp_ntz" not in str(f.type) for f in safe_dt.schema().fields)

    # Confirm that writing a naive TIMESTAMP (AT TIME ZONE output) trips the guard
    unsafe_tbl = con.execute(
        """
        SELECT
            1 AS k,
            (TIMESTAMPTZ '2026-12-21 05:00:00+00'
             AT TIME ZONE 'Australia/Sydney') AS naive_sydney_ts
        """
    ).to_arrow_table()
    unsafe_path = str(tmp_path / "direct_lake_unsafe")
    deltalake.write_deltalake(unsafe_path, unsafe_tbl)
    unsafe_dt = deltalake.DeltaTable(unsafe_path)
    assert unsafe_dt.protocol().min_reader_version >= 3
    assert any("timestamp_ntz" in str(f.type) for f in unsafe_dt.schema().fields)


def test_duckdb_utc_session_eliminates_dst_host_drift() -> None:
    """SF-1: Pinning SET TimeZone='UTC' keeps casts identical across host TZs."""
    dst_sql = (
        "SELECT "
        "CAST(TIMESTAMPTZ '2026-10-03 16:30:00+00' AS DATE) AS d, "
        "EXTRACT(hour FROM TIMESTAMPTZ '2026-10-03 16:30:00+00') AS h"
    )
    con_syd = duckdb.connect()
    con_utc = duckdb.connect()
    con_syd.execute("SET TimeZone='Australia/Sydney'")
    con_utc.execute("SET TimeZone='UTC'")

    # Unpinned sessions diverge across the Sydney DST boundary
    assert con_syd.execute(dst_sql).fetchone() == (dt.date(2026, 10, 4), 3)
    assert con_utc.execute(dst_sql).fetchone() == (dt.date(2026, 10, 3), 16)

    # Once pinned to UTC (as transform/profiles.yml requires), both match exactly
    con_syd.execute("SET TimeZone='UTC'")
    assert con_syd.execute(dst_sql).fetchone() == con_utc.execute(dst_sql).fetchone()
    assert con_syd.execute(dst_sql).fetchone() == (dt.date(2026, 10, 3), 16)


def test_window_function_scd2_is_deterministic_and_utc(tmp_path: Path) -> None:
    """MF-2 (Option A): Window-function SCD2 is deterministic, UTC, Direct Lake safe."""
    scd2_sql = """
        WITH src AS (
            SELECT * FROM (VALUES
                ('200060', 'Central Station', 'T1',
                 CAST(-33.8832 AS DOUBLE), CAST(151.2070 AS DOUBLE),
                 TIMESTAMPTZ '2026-12-18 00:00:00+00'),
                ('200060', 'Central Station', 'T1',
                 CAST(-33.8832 AS DOUBLE), CAST(151.2070 AS DOUBLE),
                 TIMESTAMPTZ '2026-12-25 00:00:00+00'),
                ('215010', 'Parramatta Station', 'T1',
                 CAST(-33.8176 AS DOUBLE), CAST(151.0051 AS DOUBLE),
                 TIMESTAMPTZ '2026-12-18 00:00:00+00'),
                ('215010', 'Parramatta Station (Updated)', 'T1,T5',
                 CAST(-33.8176 AS DOUBLE), CAST(151.0051 AS DOUBLE),
                 TIMESTAMPTZ '2026-12-25 00:00:00+00'),
                ('215010', 'Parramatta Station (Updated)', 'T1,T5',
                 CAST(-33.8176 AS DOUBLE), CAST(151.0051 AS DOUBLE),
                 TIMESTAMPTZ '2027-01-01 00:00:00+00')
            ) AS v(stop_id, stop_name, route_line, lat, lon, snapshot_ts_utc)
        ),
        hashed AS (
            SELECT
                *,
                md5(concat_ws(
                    '|', stop_name, route_line,
                    CAST(lat AS VARCHAR), CAST(lon AS VARCHAR)
                )) AS attr_hash
            FROM src
        ),
        changes AS (
            SELECT
                *,
                LAG(attr_hash) OVER (
                    PARTITION BY stop_id ORDER BY snapshot_ts_utc
                ) AS prev_hash
            FROM hashed
        ),
        versions AS (
            SELECT * FROM changes
            WHERE prev_hash IS NULL OR prev_hash <> attr_hash
        )
        SELECT
            md5(concat_ws('|', stop_id, CAST(snapshot_ts_utc AS VARCHAR)))
                AS station_sk,
            stop_id,
            stop_name,
            route_line,
            lat,
            lon,
            snapshot_ts_utc AS valid_from_utc,
            LEAD(snapshot_ts_utc) OVER (
                PARTITION BY stop_id ORDER BY snapshot_ts_utc
            ) AS valid_to_utc,
            (LEAD(snapshot_ts_utc) OVER (
                PARTITION BY stop_id ORDER BY snapshot_ts_utc
            ) IS NULL) AS is_current
        FROM versions
        ORDER BY stop_id, valid_from_utc
    """

    con1 = duckdb.connect()
    con1.execute("SET TimeZone='UTC'")
    con2 = duckdb.connect()
    con2.execute("SET TimeZone='UTC'")

    tbl1 = con1.execute(scd2_sql).to_arrow_table()
    tbl2 = con2.execute(scd2_sql).to_arrow_table()

    # Byte-identical deterministic rebuild
    assert tbl1.equals(tbl2)
    # 1 version for Central (unchanged) + 2 for Parramatta (changed once) = 3 rows
    assert tbl1.num_rows == 3
    rows = tbl1.to_pylist()
    current_by_stop = [r["stop_id"] for r in rows if r["is_current"]]
    assert sorted(current_by_stop) == ["200060", "215010"]

    # Persist to Delta and confirm Direct Lake compatibility (protocol 1/2)
    scd2_path = str(tmp_path / "dim_station_scd2")
    deltalake.write_deltalake(scd2_path, tbl1)
    dt_scd2 = deltalake.DeltaTable(scd2_path)
    assert dt_scd2.protocol().min_reader_version == 1
    assert all("timestamp_ntz" not in str(f.type) for f in dt_scd2.schema().fields)
    # Validity columns are Arrow timezone-aware timestamps
    assert pa.types.is_timestamp(tbl1.schema.field("valid_from_utc").type)
    assert tbl1.schema.field("valid_from_utc").type.tz is not None
