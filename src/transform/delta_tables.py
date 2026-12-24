"""Creating, checking and reading Delta tables; shared by Silver and Gold."""

from __future__ import annotations

from collections.abc import Iterable, Sequence
from pathlib import Path

import duckdb
import pyarrow as pa
from deltalake import DeltaTable

from src.quality.contracts import DELTA_READER_VERSION, TIMESTAMP_TYPE, Column

_ARROW_TYPES = {
    "VARCHAR": pa.string(),
    "DOUBLE": pa.float64(),
    "BIGINT": pa.int64(),
    "BOOLEAN": pa.bool_(),
    "DATE": pa.date32(),
    TIMESTAMP_TYPE: pa.timestamp("us", tz="UTC"),
}


def arrow_schema(columns: Sequence[Column]) -> pa.Schema:
    return pa.schema(
        [pa.field(c.name, _ARROW_TYPES[c.sql_type], c.nullable) for c in columns]
    )


def create_table(path: Path, columns: Sequence[Column]) -> None:
    """Create an empty Delta table unless it already exists."""
    path.mkdir(parents=True, exist_ok=True)
    DeltaTable.create(path, schema=arrow_schema(columns), mode="ignore")


def check_protocols(lakehouse_root: Path, tables: Iterable[str]) -> None:
    """Refuse stored tables that Power BI Direct Lake cannot read (ADR-003)."""
    for table in tables:
        path = lakehouse_root / table
        if not DeltaTable.is_deltatable(str(path)):
            continue
        version = DeltaTable(path).protocol().min_reader_version
        if version != DELTA_READER_VERSION:
            raise RuntimeError(
                f"{table} has Delta reader version {version}, "
                f"expected {DELTA_READER_VERSION}"
            )


def query(
    con: duckdb.DuckDBPyConnection, sql: str, columns: Sequence[Column]
) -> pa.Table:
    """Run a query and return the contract's columns, in order and typed."""
    names = [column.name for column in columns]
    return con.execute(sql).to_arrow_table().select(names).cast(arrow_schema(columns))


def read_columns(path: Path, columns: list[str]) -> pa.Table:
    """Read some columns, with text as `string`.

    The reader returns `string_view`, on which DuckDB filters fail in PyArrow.
    """
    rows = DeltaTable(path).to_pyarrow_table(columns=columns, engine="datafusion")
    fields = [
        field.with_type(pa.string()) if pa.types.is_string_view(field.type) else field
        for field in rows.schema
    ]
    return rows.cast(pa.schema(fields))
