"""Finds the Bronze batches of a source from its Parquet files and run manifests.

Row counts come from the files themselves, not from dbt, so that reconciliation
compares two independent numbers.
"""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pyarrow.compute as pc
import pyarrow.parquet as pq

from src.quality.contracts import (
    BATCH_ID_PATTERN,
    MANIFEST_STATUSES,
    MISSING_MANIFEST_STATUS,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BronzeBatch:
    """One ingestion run of one source."""

    source_table: str
    batch_id: str
    ingestion_status: str
    bronze_rows: int


def find_batches(bronze_roots: Iterable[Path], source_table: str) -> list[BronzeBatch]:
    """Return the union of manifest and Parquet batches, ordered by batch id.

    Raises ValueError when a batch id is unsafe or the Bronze layout is broken. That
    includes a SUCCESS manifest without its file: the extractors never write one,
    so the file was lost, and going on would delete the batch's rows from Silver.
    """
    statuses: dict[str, str] = {}
    manifest_rows: dict[str, int | None] = {}
    row_counts: dict[str, int] = {}
    for root in bronze_roots:
        for batch_id, status, row_count in _manifests(root, source_table):
            if batch_id in statuses:
                raise ValueError(f"Batch {batch_id} has more than one manifest")
            statuses[batch_id] = status
            manifest_rows[batch_id] = row_count
        for path in sorted((root / source_table).rglob("*.parquet")):
            batch_id, rows = _read_file_batch(path, source_table)
            if batch_id in row_counts:
                raise ValueError(f"Batch {batch_id} has more than one Bronze file")
            row_counts[batch_id] = rows

    lost = sorted(
        batch_id
        for batch_id, status in statuses.items()
        if status == "SUCCESS" and batch_id not in row_counts
    )
    if lost:
        raise ValueError(f"{source_table}: SUCCESS manifest but no Bronze file: {lost}")
    for batch_id, rows in row_counts.items():
        expected = manifest_rows.get(batch_id)
        # The file is the source of truth for row counts, so this only warns.
        if expected is not None and expected != rows:
            logger.warning(
                "%s batch %s: the manifest says %s rows, the Bronze file has %s",
                source_table,
                batch_id,
                expected,
                rows,
            )
    return [
        BronzeBatch(
            source_table=source_table,
            batch_id=batch_id,
            ingestion_status=statuses.get(batch_id, MISSING_MANIFEST_STATUS),
            bronze_rows=row_counts.get(batch_id, 0),
        )
        for batch_id in sorted(statuses.keys() | row_counts.keys())
    ]


def _manifests(root: Path, source_table: str) -> Iterator[tuple[str, str, int | None]]:
    """Yield (batch id, status, row count) for each run manifest of the source."""
    for path in sorted((root / "_manifests").rglob("*.json")):
        manifest = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(manifest, dict):
            raise ValueError(f"Manifest {path} is not a JSON object")
        if manifest.get("table_name") != source_table:
            continue
        status = manifest.get("status")
        if status not in MANIFEST_STATUSES:
            raise ValueError(f"Unknown status {status!r} in manifest {path}")
        batch_id = _checked_batch_id(manifest.get("batch_id"), path)
        yield batch_id, status, manifest.get("row_count")


def _read_file_batch(path: Path, source_table: str) -> tuple[str, int]:
    """Return the batch id and the row count of one Bronze file."""
    with pq.ParquetFile(path) as parquet:
        rows = parquet.metadata.num_rows
        batch_column = parquet.read(columns=["_batch_id"])
    if batch_column.num_columns != 1:
        raise ValueError(f"No _batch_id column in {path}")

    name_match = BATCH_ID_PATTERN.match(path.stem.removeprefix(f"{source_table}_"))
    named_id = name_match.group() if name_match else None
    if rows == 0:
        # Without rows, only the file name says which batch this is.
        return _checked_batch_id(named_id, path), 0

    batch_ids = pc.unique(batch_column.column(0)).to_pylist()
    for batch_id in batch_ids:
        _checked_batch_id(batch_id, path)
    if len(batch_ids) > 1 or named_id not in (None, batch_ids[0]):
        raise ValueError(f"{path} does not hold exactly the batch in its name")
    return batch_ids[0], rows


def _checked_batch_id(batch_id: Any, path: Path) -> str:
    """Return the id if it is safe to put into a Delta predicate."""
    if not isinstance(batch_id, str) or not BATCH_ID_PATTERN.fullmatch(batch_id):
        raise ValueError(f"Invalid batch id {batch_id!r} in {path}")
    return batch_id
