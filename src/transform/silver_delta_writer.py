"""Builds the Silver layer: runs dbt over Bronze, then writes five Delta tables.

All rules live in the dbt project under `transform/`. This module only finds the
batches, runs dbt in a throwaway DuckDB file, writes the results with `deltalake`
and checks that every Bronze row is accounted for (ADR-003).
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import subprocess
import sys
import tempfile
import uuid
from collections import Counter
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable, write_deltalake

from src.quality.contracts import (
    AUDIT_COLUMNS,
    AUDIT_PIPELINE_RUNS,
    DELTA_READER_VERSION,
    QUARANTINE_COLUMNS,
    RAW_HAZARDS,
    RAW_STATIC_STOPS,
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
from src.transform.bronze_batches import BronzeBatch, find_batches
from src.transform.weather_anomalies import write_anomaly_batch

logger = logging.getLogger(__name__)

DBT_PROJECT_DIR = Path(__file__).resolve().parents[2] / "transform"

# dbt model that holds every row of a source with its `rule_failed`.
VALIDATED_MODELS = {
    RAW_WEATHER: "stg_weather_hourly_validated",
    RAW_TRAINS: "stg_train_trip_updates_validated",
    RAW_HAZARDS: "stg_traffic_hazards_validated",
}

_ARROW_TYPES = {
    "VARCHAR": pa.string(),
    "DOUBLE": pa.float64(),
    "BIGINT": pa.int64(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    TIMESTAMP_TYPE: pa.timestamp("us", tz="UTC"),
}


def build_silver(
    bronze_root: Path,
    lakehouse_root: Path,
    *,
    inject_anomalies: bool = False,
) -> SilverRunResult:
    """Process every batch of every source; see `contracts.BuildSilver`."""
    bronze_root = Path(bronze_root).resolve()
    lakehouse_root = Path(lakehouse_root).resolve()
    run_id = str(uuid.uuid4())
    if any(character in str(bronze_root) for character in "*?["):
        # dbt finds the files with glob(), which would match nothing here.
        raise ValueError(f"Bronze root {bronze_root} contains one of * ? [")
    if not bronze_root.is_dir():
        logger.warning("Bronze root %s does not exist", bronze_root)

    with tempfile.TemporaryDirectory(
        prefix="silver_", ignore_cleanup_errors=True
    ) as temp_dir:
        work_dir = Path(temp_dir)
        anomaly_root = None
        if inject_anomalies:
            anomaly_root = work_dir / "anomalies"
            write_anomaly_batch(anomaly_root)

        # Finding the batches validates their ids, so it comes before any write.
        roots = [bronze_root] + ([anomaly_root] if anomaly_root else [])
        batches = {
            source.bronze_table: find_batches(roots, source.bronze_table)
            for source in SOURCES
        }
        # The stop list has no Silver table, but without one of its files valid
        # train rows would be rejected and deleted from Silver.
        find_batches(roots, RAW_STATIC_STOPS)
        _check_protocols(lakehouse_root)

        database = work_dir / "silver.duckdb"
        _run_dbt(bronze_root, anomaly_root, database)
        with duckdb.connect(str(database), read_only=True) as con:
            con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")
            reconciliations = _write_tables(con, lakehouse_root, batches, run_id)

    return SilverRunResult(run_id=run_id, batches=tuple(reconciliations))


def _run_dbt(bronze_root: Path, anomaly_root: Path | None, database: Path) -> None:
    """Run `dbt build` in its own process; failed dbt tests raise RuntimeError."""
    dbt_vars = {
        "bronze_root": bronze_root.as_posix(),
        "extra_bronze_root": anomaly_root.as_posix() if anomaly_root else None,
    }
    command = [
        sys.executable,
        "-m",
        "dbt.cli.main",
        "build",
        f"--project-dir={DBT_PROJECT_DIR}",
        f"--profiles-dir={DBT_PROJECT_DIR}",
        f"--target-path={database.parent / 'target'}",
        f"--log-path={database.parent / 'logs'}",
        f"--vars={json.dumps(dbt_vars)}",
        "--no-use-colors",
        "--no-version-check",
    ]
    env = os.environ | {"SILVER_DUCKDB_PATH": str(database), "PYTHONUTF8": "1"}
    result = subprocess.run(
        command,
        env=env,
        capture_output=True,
        encoding="utf-8",
        errors="replace",
        check=False,
    )
    if result.returncode != 0:
        raise RuntimeError(f"dbt build failed:\n{result.stdout}\n{result.stderr}")


def _write_tables(
    con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    batches: dict[str, list[BronzeBatch]],
    run_id: str,
) -> list[BatchReconciliation]:
    """Write quarantine, reconcile, then write Silver and finally the audit rows."""
    for source in SOURCES:
        _create_table(lakehouse_root / source.silver_table, source.columns)
    quarantine_path = lakehouse_root / SILVER_QUARANTINE
    audit_path = lakehouse_root / AUDIT_PIPELINE_RUNS
    _create_table(quarantine_path, QUARANTINE_COLUMNS)
    _create_table(audit_path, AUDIT_COLUMNS)

    for source_table, source_batches in batches.items():
        rejected = _query(
            con,
            f"SELECT * FROM {SILVER_QUARANTINE} WHERE source_table = '{source_table}'",
            QUARANTINE_COLUMNS,
        )
        _replace_batches(quarantine_path, source_table, source_batches, rejected)

    reconciliations = _reconcile(con, quarantine_path, batches)
    unbalanced = [batch for batch in reconciliations if not batch.is_balanced]
    if unbalanced:
        raise RuntimeError(f"Batches do not reconcile: {unbalanced}")

    for source in SOURCES:
        _merge_silver(con, lakehouse_root, source, batches[source.bronze_table])
        _check_silver(con, lakehouse_root, source, batches[source.bronze_table])

    processed_ts = datetime.now(UTC)
    for source_table, source_batches in batches.items():
        statuses = {batch.batch_id: batch.ingestion_status for batch in source_batches}
        audit_rows = [
            {
                "source_table": source_table,
                "_batch_id": counts.batch_id,
                "run_id": run_id,
                "ingestion_status": statuses[counts.batch_id],
                "bronze_rows": counts.bronze_rows,
                "rows_offered_to_merge": counts.rows_offered_to_merge,
                "rows_quarantined": counts.rows_quarantined,
                "processed_ts_utc": processed_ts,
            }
            for counts in reconciliations
            if counts.source_table == source_table
        ]
        _replace_batches(
            audit_path,
            source_table,
            source_batches,
            pa.Table.from_pylist(audit_rows, schema=_arrow_schema(AUDIT_COLUMNS)),
        )
    return reconciliations


def _reconcile(
    con: duckdb.DuckDBPyConnection,
    quarantine_path: Path,
    batches: dict[str, list[BronzeBatch]],
) -> list[BatchReconciliation]:
    """Compare Bronze files, accepted rows and the stored quarantine table."""
    stored = _read_columns(quarantine_path, ["source_table", "_batch_id"])
    quarantined = Counter(
        zip(
            stored.column("source_table").to_pylist(),
            stored.column("_batch_id").to_pylist(),
            strict=True,
        )
    )
    reconciliations = []
    for source_table, source_batches in batches.items():
        accepted = dict(
            con.execute(
                f"SELECT _batch_id, COUNT(*) FROM {VALIDATED_MODELS[source_table]} "
                "WHERE rule_failed IS NULL GROUP BY _batch_id"
            ).fetchall()
        )
        reconciliations += [
            BatchReconciliation(
                source_table=source_table,
                batch_id=batch.batch_id,
                bronze_rows=batch.bronze_rows,
                rows_offered_to_merge=accepted.get(batch.batch_id, 0),
                rows_quarantined=quarantined[source_table, batch.batch_id],
            )
            for batch in source_batches
        ]
    return reconciliations


def _replace_batches(
    path: Path, source_table: str, batches: list[BronzeBatch], rows: pa.Table
) -> None:
    """Atomically replace all rows of the given batches, even with no new rows."""
    if batches:
        write_deltalake(
            path,
            rows,
            mode="overwrite",
            predicate=f"source_table = '{source_table}' "
            f"AND _batch_id IN ({_batch_id_list(batches)})",
        )


def _merge_silver(
    con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    source: SourceContract,
    batches: list[BronzeBatch],
) -> None:
    """MERGE the winning rows of this run into the Silver table.

    A stored row from a batch outside this run is only replaced by a later
    ingestion. A stored row from a batch in this run is always brought in line
    with the new result: updated, or deleted when its batch no longer yields it.
    """
    if not batches:
        return
    in_this_run = f"t._batch_id IN ({_batch_id_list(batches)})"
    (
        DeltaTable(lakehouse_root / source.silver_table)
        .merge(
            _query(con, f"SELECT * FROM {source.silver_table}", source.columns),
            predicate=" AND ".join(f"t.{key} = s.{key}" for key in source.merge_key),
            source_alias="s",
            target_alias="t",
        )
        .when_matched_update_all(
            predicate=f"{in_this_run} "
            "OR s._ingestion_ts_utc > t._ingestion_ts_utc "
            "OR (s._ingestion_ts_utc = t._ingestion_ts_utc "
            "AND s._batch_id > t._batch_id)"
        )
        .when_not_matched_insert_all()
        .when_not_matched_by_source_delete(predicate=in_this_run)
        .execute()
    )


def _check_silver(
    con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    source: SourceContract,
    batches: list[BronzeBatch],
) -> None:
    """Check the stored table: unique keys, and exactly the accepted keys.

    Rows of batches that are not in this run are allowed besides those keys.
    """
    if not batches:
        return
    keys = ", ".join(source.merge_key)
    con.register(
        "stored",
        _read_columns(
            lakehouse_root / source.silver_table, [*source.merge_key, "_batch_id"]
        ),
    )
    duplicates, missing, unexpected = con.execute(
        f"""
        WITH accepted AS (
            SELECT DISTINCT {keys}, true AS is_accepted
            FROM {VALIDATED_MODELS[source.bronze_table]}
            WHERE rule_failed IS NULL
        ),
        compared AS (
            SELECT stored._batch_id, accepted.is_accepted
            FROM stored FULL OUTER JOIN accepted USING ({keys})
        )
        SELECT
            (SELECT COUNT(*) FROM stored)
                - (SELECT COUNT(*) FROM (SELECT DISTINCT {keys} FROM stored)),
            COUNT(*) FILTER (WHERE _batch_id IS NULL),
            COUNT(*) FILTER (
                WHERE is_accepted IS NULL
                AND _batch_id IN (SELECT unnest(?))
            )
        FROM compared
        """,
        [[batch.batch_id for batch in batches]],
    ).fetchone()
    con.unregister("stored")
    if duplicates or missing or unexpected:
        raise RuntimeError(
            f"{source.silver_table} does not match the accepted keys: "
            f"{duplicates} duplicate, {missing} missing, {unexpected} unexpected"
        )


def _check_protocols(lakehouse_root: Path) -> None:
    """Refuse stored tables that Power BI Direct Lake cannot read (ADR-003)."""
    tables = [source.silver_table for source in SOURCES]
    for table in (*tables, SILVER_QUARANTINE, AUDIT_PIPELINE_RUNS):
        path = lakehouse_root / table
        if not DeltaTable.is_deltatable(str(path)):
            continue
        version = DeltaTable(path).protocol().min_reader_version
        if version != DELTA_READER_VERSION:
            raise RuntimeError(
                f"{table} has Delta reader version {version}, "
                f"expected {DELTA_READER_VERSION}"
            )


def _create_table(path: Path, columns: Sequence[Column]) -> None:
    """Create an empty Delta table unless it already exists."""
    path.mkdir(parents=True, exist_ok=True)
    DeltaTable.create(path, schema=_arrow_schema(columns), mode="ignore")


def _arrow_schema(columns: Sequence[Column]) -> pa.Schema:
    return pa.schema(
        [pa.field(c.name, _ARROW_TYPES[c.sql_type], c.nullable) for c in columns]
    )


def _query(
    con: duckdb.DuckDBPyConnection, sql: str, columns: Sequence[Column]
) -> pa.Table:
    """Run a query and return the contract's columns, in order and typed."""
    names = [column.name for column in columns]
    return con.execute(sql).to_arrow_table().select(names).cast(_arrow_schema(columns))


def _read_columns(path: Path, columns: list[str]) -> pa.Table:
    return DeltaTable(path).to_pyarrow_table(columns=columns, engine="datafusion")


def _batch_id_list(batches: list[BronzeBatch]) -> str:
    """SQL list of batch ids; `find_batches` has checked that they are safe."""
    return ", ".join(f"'{batch.batch_id}'" for batch in batches)


def main(argv: Sequence[str] | None = None) -> int:
    """Command line entry point."""
    parser = argparse.ArgumentParser(description="Build the Silver Delta tables.")
    parser.add_argument("--bronze-root", type=Path, required=True)
    parser.add_argument("--lakehouse-root", type=Path, required=True)
    parser.add_argument(
        "--inject-anomalies",
        action="store_true",
        help="Add a synthetic weather batch; only for a throwaway lakehouse root.",
    )
    args = parser.parse_args(argv)
    result = build_silver(
        args.bronze_root, args.lakehouse_root, inject_anomalies=args.inject_anomalies
    )
    for batch in result.batches:
        print(
            f"{batch.source_table} {batch.batch_id}: bronze={batch.bronze_rows} "
            f"accepted={batch.rows_offered_to_merge} "
            f"quarantined={batch.rows_quarantined}"
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
