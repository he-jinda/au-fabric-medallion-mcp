"""Thin dbt-duckdb + deltalake orchestration for the Silver layer (ADR-003).

Executes the SQL-first dbt project in ``transform/`` against a disposable DuckDB
database, persists the five contract-governed Delta Lake tables under
``lakehouse_root``, verifies post-MERGE key uniqueness, Direct Lake protocol
compatibility, and independent per-batch Bronze reconciliation.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import subprocess
import sys
import tempfile
import uuid
from datetime import UTC, datetime
from pathlib import Path

import deltalake
import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from src.ingestion.base_extractor import to_sydney_iso
from src.quality.contracts import (
    ANOMALY_WEATHER_BATCH_ID,
    AUDIT_COLUMNS,
    AUDIT_PIPELINE_RUNS,
    BATCH_ID_PATTERN,
    DELTA_READER_VERSION,
    MANIFEST_STATUSES,
    MISSING_MANIFEST_STATUS,
    QUARANTINE_COLUMNS,
    RAW_HAZARDS,
    RAW_TRAINS,
    RAW_WEATHER,
    SESSION_TIMEZONE,
    SILVER_QUARANTINE,
    SOURCES,
    TIMESTAMP_TYPE,
    BatchReconciliation,
    Column,
    SilverRunResult,
    SourceContract,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
TRANSFORM_DIR = REPO_ROOT / "transform"

_STAGING_MODEL_BY_BRONZE: dict[str, str] = {
    RAW_WEATHER: "stg_weather_hourly",
    RAW_TRAINS: "stg_train_delays",
    RAW_HAZARDS: "stg_traffic_hazards",
}
_VALID_BRONZE_TABLES: frozenset[str] = frozenset(s.bronze_table for s in SOURCES)


def _sql_type_to_arrow(sql_type: str) -> pa.DataType:
    """Map a DuckDB SQL type declared in contracts.py to its PyArrow DataType."""
    if sql_type == "VARCHAR":
        return pa.string()
    if sql_type == "DOUBLE":
        return pa.float64()
    if sql_type == "BIGINT":
        return pa.int64()
    if sql_type == "BOOLEAN":
        return pa.bool_()
    if sql_type == "DATE":
        return pa.date32()
    if sql_type == TIMESTAMP_TYPE:
        return pa.timestamp("us", tz=SESSION_TIMEZONE)
    raise ValueError(f"Unsupported contract SQL type: {sql_type!r}")


def _contract_arrow_schema(columns: tuple[Column, ...]) -> pa.Schema:
    """Build an exact PyArrow schema from a contracts.py column tuple."""
    return pa.schema(
        [
            pa.field(col.name, _sql_type_to_arrow(col.sql_type), nullable=col.nullable)
            for col in columns
        ]
    )


def _validate_batch_id(batch_id: object, source_table: str) -> str:
    """Ensure batch_id matches BATCH_ID_PATTERN before any Delta predicate use."""
    if not isinstance(batch_id, str) or not BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError(
            f"Invalid batch_id {batch_id!r} for source {source_table!r}: "
            f"must match {BATCH_ID_PATTERN.pattern!r}"
        )
    return batch_id


def _validate_source_table(source_table: str) -> str:
    """Ensure source_table is a known Bronze source before predicate interpolation."""
    if source_table not in _VALID_BRONZE_TABLES:
        raise ValueError(f"Unknown Bronze source_table: {source_table!r}")
    return source_table


def _find_dbt_executable() -> str:
    """Locate the dbt CLI inside the active Python environment or PATH."""
    env_dir = Path(sys.executable).parent
    for candidate in ("dbt.exe", "dbt"):
        exe = env_dir / candidate
        if exe.exists():
            return str(exe)
    found = shutil.which("dbt")
    if found:
        return found
    raise RuntimeError("dbt CLI not found in current Python environment or PATH.")


def _write_synthetic_anomaly_weather_parquet(output_path: Path) -> Path:
    """Create a deterministic synthetic weather batch matching every WEATHER_RULES rule.

    Written exclusively to a temporary directory outside bronze_root.
    Every row uses ANOMALY_WEATHER_BATCH_ID and _ingestion_ts_utc 1970-01-01T00:00Z.
    """
    ingestion_ts = datetime(1970, 1, 1, 0, 0, 0, tzinfo=UTC)
    payload_hash = hashlib.sha256(b"synthetic_anomaly_weather_batch_v1").hexdigest()

    ts_00 = datetime(1970, 1, 1, 0, 0, 0, tzinfo=UTC)
    ts_01 = datetime(1970, 1, 1, 1, 0, 0, tzinfo=UTC)
    ts_02 = datetime(1970, 1, 1, 2, 0, 0, tzinfo=UTC)
    ts_03 = datetime(1970, 1, 1, 3, 0, 0, tzinfo=UTC)
    ts_04 = datetime(1970, 1, 1, 4, 0, 0, tzinfo=UTC)

    # 8 deterministic rows:
    # - Row 1: accepted (SYD_CBD @ 00:00Z)
    # - Row 2: quarantined WEATHER_DUPLICATE_IN_BATCH (superseded by Row 3)
    # - Row 3: accepted (SYD_PARRAMATTA @ 00:00Z, furthest down file)
    # - Row 4: quarantined WEATHER_NULL_KEY (NULL corridor_code)
    # - Row 5: quarantined WEATHER_NULL_KEY (NULL event_ts_utc)
    # - Row 6: quarantined TEMP_OUT_OF_BOUNDS (99.9 C)
    # - Row 7: quarantined HUMIDITY_OUT_OF_BOUNDS (150.0 %)
    # - Row 8: quarantined NEGATIVE_PRECIPITATION (-2.5 mm)
    rows: list[dict[str, object]] = [
        {
            "corridor_code": "SYD_CBD",
            "latitude": -33.8688,
            "longitude": 151.2093,
            "event_ts_utc": ts_00,
            "event_ts_sydney": to_sydney_iso(ts_00),
            "temperature_2m": 22.0,
            "relative_humidity_2m": 60.0,
            "precipitation": 0.0,
            "wind_speed_10m": 12.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_PARRAMATTA",
            "latitude": -33.8151,
            "longitude": 151.0011,
            "event_ts_utc": ts_00,
            "event_ts_sydney": to_sydney_iso(ts_00),
            "temperature_2m": 20.0,
            "relative_humidity_2m": 55.0,
            "precipitation": 0.5,
            "wind_speed_10m": 10.0,
            "weather_code": 1,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_PARRAMATTA",
            "latitude": -33.8151,
            "longitude": 151.0011,
            "event_ts_utc": ts_00,
            "event_ts_sydney": to_sydney_iso(ts_00),
            "temperature_2m": 21.5,
            "relative_humidity_2m": 58.0,
            "precipitation": 0.2,
            "wind_speed_10m": 11.0,
            "weather_code": 1,
            "api_mode": "incremental",
        },
        {
            "corridor_code": None,
            "latitude": -33.8688,
            "longitude": 151.2093,
            "event_ts_utc": ts_01,
            "event_ts_sydney": to_sydney_iso(ts_01),
            "temperature_2m": 22.0,
            "relative_humidity_2m": 50.0,
            "precipitation": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_HORNSBY",
            "latitude": -33.7025,
            "longitude": 151.0994,
            "event_ts_utc": None,
            "event_ts_sydney": None,
            "temperature_2m": 22.0,
            "relative_humidity_2m": 50.0,
            "precipitation": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_CBD",
            "latitude": -33.8688,
            "longitude": 151.2093,
            "event_ts_utc": ts_02,
            "event_ts_sydney": to_sydney_iso(ts_02),
            "temperature_2m": 99.9,
            "relative_humidity_2m": 50.0,
            "precipitation": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_CBD",
            "latitude": -33.8688,
            "longitude": 151.2093,
            "event_ts_utc": ts_03,
            "event_ts_sydney": to_sydney_iso(ts_03),
            "temperature_2m": 25.0,
            "relative_humidity_2m": 150.0,
            "precipitation": 0.0,
            "wind_speed_10m": 10.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
        {
            "corridor_code": "SYD_CBD",
            "latitude": -33.8688,
            "longitude": 151.2093,
            "event_ts_utc": ts_04,
            "event_ts_sydney": to_sydney_iso(ts_04),
            "temperature_2m": 25.0,
            "relative_humidity_2m": 50.0,
            "precipitation": -2.5,
            "wind_speed_10m": 10.0,
            "weather_code": 0,
            "api_mode": "incremental",
        },
    ]

    for row in rows:
        row["_source_system"] = "open_meteo"
        row["_ingestion_ts_utc"] = ingestion_ts
        row["_batch_id"] = ANOMALY_WEATHER_BATCH_ID
        row["_raw_payload_hash"] = payload_hash

    schema = pa.schema(
        [
            pa.field("corridor_code", pa.string()),
            pa.field("latitude", pa.float64()),
            pa.field("longitude", pa.float64()),
            pa.field("event_ts_utc", pa.timestamp("us", tz="UTC")),
            pa.field("event_ts_sydney", pa.string()),
            pa.field("temperature_2m", pa.float64()),
            pa.field("relative_humidity_2m", pa.float64()),
            pa.field("precipitation", pa.float64()),
            pa.field("wind_speed_10m", pa.float64()),
            pa.field("weather_code", pa.int64()),
            pa.field("api_mode", pa.string()),
            pa.field("_source_system", pa.string()),
            pa.field("_ingestion_ts_utc", pa.timestamp("us", tz="UTC")),
            pa.field("_batch_id", pa.string()),
            pa.field("_raw_payload_hash", pa.string()),
        ]
    )
    table = pa.Table.from_pylist(rows, schema=schema)
    pq.write_table(table, output_path)
    return output_path


def _read_manifests(bronze_root: Path) -> dict[tuple[str, str], str]:
    """Read run manifests under bronze_root/_manifests for SOURCES tables."""
    manifests_root = bronze_root / "_manifests"
    statuses: dict[tuple[str, str], str] = {}
    if not manifests_root.exists():
        return statuses

    for manifest_path in sorted(manifests_root.rglob("*.json")):
        payload = json.loads(manifest_path.read_text(encoding="utf-8"))
        table_name = payload.get("table_name")
        if table_name not in _VALID_BRONZE_TABLES:
            continue
        batch_id = _validate_batch_id(payload.get("batch_id"), table_name)
        status = payload.get("status")
        if status not in MANIFEST_STATUSES:
            raise ValueError(
                f"Invalid manifest status {status!r} in {manifest_path}: "
                f"expected one of {MANIFEST_STATUSES}"
            )
        statuses[(table_name, batch_id)] = status
    return statuses


def _count_bronze_parquet_batches(
    bronze_root: Path,
    extra_weather_parquet: Path | None,
) -> dict[str, dict[str, int]]:
    """Independently count Bronze rows per _batch_id directly from Parquet files."""
    con = duckdb.connect()
    try:
        con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")
        counts: dict[str, dict[str, int]] = {}
        for source in SOURCES:
            source_dir = bronze_root / source.bronze_table
            files: list[str] = (
                [p.as_posix() for p in sorted(source_dir.rglob("*.parquet"))]
                if source_dir.exists()
                else []
            )
            if source.bronze_table == RAW_WEATHER and extra_weather_parquet is not None:
                files.append(extra_weather_parquet.as_posix())

            batch_counts: dict[str, int] = {}
            if files:
                rows = con.execute(
                    """
                    SELECT _batch_id, COUNT(*) AS row_cnt
                    FROM read_parquet(
                        $1, hive_partitioning = false, union_by_name = true
                    )
                    GROUP BY _batch_id
                    """,
                    [files],
                ).fetchall()
                for raw_batch_id, row_cnt in rows:
                    valid_id = _validate_batch_id(raw_batch_id, source.bronze_table)
                    batch_counts[valid_id] = int(row_cnt)
            counts[source.bronze_table] = batch_counts
        return counts
    finally:
        con.close()


def _run_dbt_build(
    bronze_root: Path,
    duckdb_path: Path,
    target_dir: Path,
    log_dir: Path,
    run_ts_utc: datetime,
    extra_weather_parquet: Path | None,
) -> None:
    """Invoke `dbt build` for transform/ against the disposable DuckDB database."""
    dbt_exe = _find_dbt_executable()
    dbt_vars = {
        "bronze_root": bronze_root.as_posix(),
        "run_ts_utc": run_ts_utc.astimezone(UTC).isoformat(),
        "extra_weather_parquet": (
            extra_weather_parquet.as_posix()
            if extra_weather_parquet is not None
            else ""
        ),
    }
    env = {
        **os.environ,
        "DBT_DUCKDB_PATH": duckdb_path.as_posix(),
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
    }
    cmd = [
        dbt_exe,
        "build",
        "--project-dir",
        str(TRANSFORM_DIR),
        "--profiles-dir",
        str(TRANSFORM_DIR),
        "--target-path",
        str(target_dir),
        "--log-path",
        str(log_dir),
        "--vars",
        json.dumps(dbt_vars),
    ]
    result = subprocess.run(
        cmd,
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(
            f"dbt build failed (exit {result.returncode}):\n"
            f"{result.stdout}\n{result.stderr}"
        )


def _ensure_delta_table(table_path: Path, schema: pa.Schema) -> deltalake.DeltaTable:
    """Create an empty Delta table with the contract schema if it does not exist."""
    if not (table_path / "_delta_log").exists():
        deltalake.write_deltalake(str(table_path), schema.empty_table())
    return deltalake.DeltaTable(str(table_path))


def _assert_direct_lake_compatible(dt: deltalake.DeltaTable, table_name: str) -> None:
    """Assert reader protocol 1 and zero timestamp_ntz columns (ADR-003)."""
    proto = dt.protocol()
    if proto.min_reader_version != DELTA_READER_VERSION:
        raise RuntimeError(
            f"Delta table {table_name!r} has min_reader_version="
            f"{proto.min_reader_version}, expected {DELTA_READER_VERSION}"
        )
    ntz_cols = [
        f.name for f in dt.schema().fields if "timestamp_ntz" in str(f.type).lower()
    ]
    if ntz_cols:
        raise RuntimeError(
            f"Delta table {table_name!r} contains Direct Lake-incompatible "
            f"timestamp_ntz columns: {ntz_cols}"
        )


def _assert_merge_key_uniqueness(
    dt: deltalake.DeltaTable,
    source: SourceContract,
) -> None:
    """Assert zero duplicate merge keys on the persisted Silver Delta table."""
    stored = dt.to_pyarrow_table(engine="datafusion")
    if stored.num_rows == 0:
        return
    con = duckdb.connect()
    try:
        con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")
        con.register("stored_silver", stored)
        key_cols = ", ".join(source.merge_key)
        dup_count = con.execute(
            f"""
            SELECT COUNT(*) FROM (
                SELECT {key_cols}
                FROM stored_silver
                GROUP BY {key_cols}
                HAVING COUNT(*) > 1
            )
            """
        ).fetchone()[0]
        if dup_count > 0:
            raise RuntimeError(
                f"Post-MERGE duplicate key violation in {source.silver_table!r}: "
                f"{dup_count} duplicate keys"
            )
    finally:
        con.close()


def _merge_silver_table(
    dbt_con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    source: SourceContract,
) -> None:
    """MERGE a dbt-built Silver table into its Delta Lake table idempotently."""
    schema = _contract_arrow_schema(source.columns)
    col_sql = ", ".join(f'"{col.name}"' for col in source.columns)
    arrow_tbl = dbt_con.execute(
        f"SELECT {col_sql} FROM {source.silver_table}"
    ).to_arrow_table()
    arrow_tbl = arrow_tbl.cast(schema)

    table_path = lakehouse_root / source.silver_table
    dt = _ensure_delta_table(table_path, schema)

    if arrow_tbl.num_rows > 0:
        merge_predicate = " AND ".join(f"t.{key} = s.{key}" for key in source.merge_key)
        # Latest _ingestion_ts_utc wins; ties break by greatest _batch_id.
        update_predicate = (
            "s._ingestion_ts_utc > t._ingestion_ts_utc "
            "OR (s._ingestion_ts_utc = t._ingestion_ts_utc "
            "AND s._batch_id >= t._batch_id)"
        )
        (
            dt.merge(
                arrow_tbl,
                predicate=merge_predicate,
                source_alias="s",
                target_alias="t",
            )
            .when_matched_update_all(predicate=update_predicate)
            .when_not_matched_insert_all()
            .execute()
        )
        dt = deltalake.DeltaTable(str(table_path))

    _assert_direct_lake_compatible(dt, source.silver_table)
    _assert_merge_key_uniqueness(dt, source)


def _replace_quarantine_batches(
    dbt_con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    batches_by_source: dict[str, list[str]],
) -> deltalake.DeltaTable:
    """Persist silver_quarantine via atomic per-batch replace (incl. 0-reject)."""
    schema = _contract_arrow_schema(QUARANTINE_COLUMNS)
    col_sql = ", ".join(f'"{col.name}"' for col in QUARANTINE_COLUMNS)
    q_path = lakehouse_root / SILVER_QUARANTINE
    _ensure_delta_table(q_path, schema)

    for source in SOURCES:
        src_name = _validate_source_table(source.bronze_table)
        for batch_id in batches_by_source[src_name]:
            valid_id = _validate_batch_id(batch_id, src_name)
            batch_tbl = dbt_con.execute(
                f"SELECT {col_sql} FROM {SILVER_QUARANTINE} "
                "WHERE source_table = ? AND _batch_id = ?",
                [src_name, valid_id],
            ).to_arrow_table()
            batch_tbl = batch_tbl.cast(schema)
            predicate = f"source_table = '{src_name}' AND _batch_id = '{valid_id}'"
            deltalake.write_deltalake(
                str(q_path),
                batch_tbl,
                mode="overwrite",
                predicate=predicate,
            )

    dt = deltalake.DeltaTable(str(q_path))
    _assert_direct_lake_compatible(dt, SILVER_QUARANTINE)
    return dt


def _count_stored_quarantine(
    quarantine_dt: deltalake.DeltaTable,
) -> dict[tuple[str, str], int]:
    """Independently count quarantined rows per (source_table, _batch_id) from Delta."""
    stored = quarantine_dt.to_pyarrow_table(engine="datafusion")
    if stored.num_rows == 0:
        return {}
    con = duckdb.connect()
    try:
        con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")
        con.register("stored_quarantine", stored)
        rows = con.execute(
            """
            SELECT source_table, _batch_id, COUNT(*) AS q_cnt
            FROM stored_quarantine
            GROUP BY source_table, _batch_id
            """
        ).fetchall()
        return {(str(src), str(bid)): int(cnt) for src, bid, cnt in rows}
    finally:
        con.close()


def _count_offered_rows(
    dbt_con: duckdb.DuckDBPyConnection,
) -> dict[tuple[str, str], int]:
    """Count accepted rows offered to MERGE per (source_table, _batch_id)."""
    offered: dict[tuple[str, str], int] = {}
    for source in SOURCES:
        stg_model = _STAGING_MODEL_BY_BRONZE[source.bronze_table]
        rows = dbt_con.execute(
            f"""
            SELECT _batch_id, COUNT(*) AS offered_cnt
            FROM {stg_model}
            WHERE rule_failed IS NULL
            GROUP BY _batch_id
            """
        ).fetchall()
        for bid, cnt in rows:
            offered[(source.bronze_table, str(bid))] = int(cnt)
    return offered


def _write_audit_batches(
    lakehouse_root: Path,
    reconciliations: list[BatchReconciliation],
    manifest_statuses: dict[tuple[str, str], str],
    run_id: str,
    run_ts_utc: datetime,
) -> None:
    """Persist audit_pipeline_runs via atomic per-batch replace."""
    schema = _contract_arrow_schema(AUDIT_COLUMNS)
    audit_path = lakehouse_root / AUDIT_PIPELINE_RUNS
    _ensure_delta_table(audit_path, schema)

    for rec in reconciliations:
        src_name = _validate_source_table(rec.source_table)
        valid_id = _validate_batch_id(rec.batch_id, src_name)
        status = manifest_statuses.get((src_name, valid_id), MISSING_MANIFEST_STATUS)
        row_tbl = pa.Table.from_pylist(
            [
                {
                    "source_table": src_name,
                    "_batch_id": valid_id,
                    "run_id": run_id,
                    "ingestion_status": status,
                    "bronze_rows": rec.bronze_rows,
                    "rows_offered_to_merge": rec.rows_offered_to_merge,
                    "rows_quarantined": rec.rows_quarantined,
                    "processed_ts_utc": run_ts_utc,
                }
            ],
            schema=schema,
        )
        predicate = f"source_table = '{src_name}' AND _batch_id = '{valid_id}'"
        deltalake.write_deltalake(
            str(audit_path),
            row_tbl,
            mode="overwrite",
            predicate=predicate,
        )

    dt = deltalake.DeltaTable(str(audit_path))
    _assert_direct_lake_compatible(dt, AUDIT_PIPELINE_RUNS)


def build_silver(
    bronze_root: Path,
    lakehouse_root: Path,
    *,
    inject_anomalies: bool = False,
) -> SilverRunResult:
    """Process every batch of every source in SOURCES into Delta Silver tables."""
    bronze_dir = Path(bronze_root).resolve()
    lakehouse_dir = Path(lakehouse_root).resolve()
    lakehouse_dir.mkdir(parents=True, exist_ok=True)

    run_ts_utc = datetime.now(UTC)
    run_id = f"silver_{run_ts_utc.strftime('%Y%m%dT%H%M%SZ')}_{uuid.uuid4().hex[:8]}"

    with tempfile.TemporaryDirectory(prefix="au_fabric_silver_") as tmp_name:
        tmp_dir = Path(tmp_name)
        extra_weather_parquet: Path | None = None
        if inject_anomalies:
            extra_weather_parquet = _write_synthetic_anomaly_weather_parquet(
                tmp_dir / f"{RAW_WEATHER}_{ANOMALY_WEATHER_BATCH_ID}.parquet"
            )

        # 1. Discover & validate all batches independently before any writes.
        manifest_statuses = _read_manifests(bronze_dir)
        bronze_counts = _count_bronze_parquet_batches(bronze_dir, extra_weather_parquet)

        batches_by_source: dict[str, list[str]] = {}
        for source in SOURCES:
            parquet_ids = set(bronze_counts[source.bronze_table].keys())
            manifest_ids = {
                bid for (tbl, bid) in manifest_statuses if tbl == source.bronze_table
            }
            all_ids = sorted(parquet_ids | manifest_ids)
            for bid in all_ids:
                _validate_batch_id(bid, source.bronze_table)
            batches_by_source[source.bronze_table] = all_ids

        # 2. Run dbt build against disposable DuckDB database.
        duckdb_path = tmp_dir / "medallion.duckdb"
        _run_dbt_build(
            bronze_root=bronze_dir,
            duckdb_path=duckdb_path,
            target_dir=tmp_dir / "target",
            log_dir=tmp_dir / "logs",
            run_ts_utc=run_ts_utc,
            extra_weather_parquet=extra_weather_parquet,
        )

        # 3. Persist Delta tables and verify independent per-batch reconciliation.
        dbt_con = duckdb.connect(str(duckdb_path), read_only=True)
        try:
            dbt_con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")

            for source in SOURCES:
                _merge_silver_table(dbt_con, lakehouse_dir, source)

            quarantine_dt = _replace_quarantine_batches(
                dbt_con, lakehouse_dir, batches_by_source
            )
            stored_q_counts = _count_stored_quarantine(quarantine_dt)
            offered_counts = _count_offered_rows(dbt_con)
        finally:
            dbt_con.close()

        reconciliations: list[BatchReconciliation] = []
        for source in SOURCES:
            src_name = source.bronze_table
            for batch_id in batches_by_source[src_name]:
                rec = BatchReconciliation(
                    source_table=src_name,
                    batch_id=batch_id,
                    bronze_rows=bronze_counts[src_name].get(batch_id, 0),
                    rows_offered_to_merge=offered_counts.get((src_name, batch_id), 0),
                    rows_quarantined=stored_q_counts.get((src_name, batch_id), 0),
                )
                if not rec.is_balanced:
                    raise RuntimeError(
                        f"Per-batch reconciliation failed for {src_name}/{batch_id}: "
                        f"bronze_rows={rec.bronze_rows}, "
                        f"rows_offered_to_merge={rec.rows_offered_to_merge}, "
                        f"rows_quarantined={rec.rows_quarantined}"
                    )
                reconciliations.append(rec)

        _write_audit_batches(
            lakehouse_root=lakehouse_dir,
            reconciliations=reconciliations,
            manifest_statuses=manifest_statuses,
            run_id=run_id,
            run_ts_utc=run_ts_utc,
        )

        return SilverRunResult(run_id=run_id, batches=tuple(reconciliations))
