"""Builds the Silver layer: runs dbt over Bronze, then writes five Delta tables.

All rules live in the dbt project under `transform/`. This module only finds the
batches, runs dbt in a throwaway DuckDB file, writes the results with `deltalake`
and checks that every Bronze row is accounted for (ADR-003).
"""

from __future__ import annotations

import argparse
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
    QUARANTINE_COLUMNS,
    RAW_HAZARDS,
    RAW_STATIC_STOPS,
    RAW_TRAINS,
    RAW_WEATHER,
    SESSION_TIMEZONE,
    SILVER_QUARANTINE,
    SOURCES,
    BatchReconciliation,
    SilverRunResult,
    SourceContract,
)
from src.transform.bronze_batches import BronzeBatch, find_batches
from src.transform.dbt_runner import run_dbt
from src.transform.delta_tables import (
    arrow_schema,
    check_protocols,
    create_table,
    query,
    read_columns,
)
from src.transform.weather_anomalies import write_anomaly_batch

# dbt model that holds every row of a source with its `rule_failed`.
VALIDATED_MODELS = {
    RAW_WEATHER: "stg_weather_hourly_validated",
    RAW_TRAINS: "stg_train_trip_updates_validated",
    RAW_HAZARDS: "stg_traffic_hazards_validated",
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
        raise FileNotFoundError(f"Bronze root {bronze_root} does not exist")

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
        check_protocols(
            lakehouse_root,
            [source.silver_table for source in SOURCES]
            + [SILVER_QUARANTINE, AUDIT_PIPELINE_RUNS],
        )

        database = work_dir / "silver.duckdb"
        _run_dbt(bronze_root, anomaly_root, database)
        with duckdb.connect(str(database), read_only=True) as con:
            con.execute(f"SET TimeZone = '{SESSION_TIMEZONE}'")
            reconciliations = _write_tables(con, lakehouse_root, batches, run_id)

    return SilverRunResult(run_id=run_id, batches=tuple(reconciliations))


def _run_dbt(bronze_root: Path, anomaly_root: Path | None, database: Path) -> None:
    run_dbt(
        database,
        {
            "bronze_root": bronze_root.as_posix(),
            "extra_bronze_root": anomaly_root.as_posix() if anomaly_root else None,
        },
    )


def _write_tables(
    con: duckdb.DuckDBPyConnection,
    lakehouse_root: Path,
    batches: dict[str, list[BronzeBatch]],
    run_id: str,
) -> list[BatchReconciliation]:
    """Write quarantine, reconcile, then write Silver and finally the audit rows."""
    for source in SOURCES:
        create_table(lakehouse_root / source.silver_table, source.columns)
    quarantine_path = lakehouse_root / SILVER_QUARANTINE
    audit_path = lakehouse_root / AUDIT_PIPELINE_RUNS
    create_table(quarantine_path, QUARANTINE_COLUMNS)
    create_table(audit_path, AUDIT_COLUMNS)

    for source_table, source_batches in batches.items():
        rejected = query(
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
            pa.Table.from_pylist(audit_rows, schema=arrow_schema(AUDIT_COLUMNS)),
        )
    return reconciliations


def _reconcile(
    con: duckdb.DuckDBPyConnection,
    quarantine_path: Path,
    batches: dict[str, list[BronzeBatch]],
) -> list[BatchReconciliation]:
    """Compare Bronze files, accepted rows and the stored quarantine table."""
    stored = read_columns(quarantine_path, ["source_table", "_batch_id"])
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
            query(con, f"SELECT * FROM {source.silver_table}", source.columns),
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
        read_columns(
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
