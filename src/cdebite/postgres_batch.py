"""Extract one PostgreSQL update window to Parquet from a single consistent snapshot."""

import json
from datetime import datetime
from pathlib import Path
from typing import NamedTuple

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
from psycopg import sql

from cdebite.lake_batch import Batch, sha256_base64
from cdebite.postgres_source import SourceError

# Key and change column per table. The key breaks ties between rows changed at
# the same instant. Couriers and order lines have no update time, so their
# windows select newly created rows.
WINDOW_TABLES = {
    "couriers": ("courier_id", "created_at"),
    "order_items": ("order_item_id", "created_at"),
    "orders": ("order_id", "updated_at"),
    "payments": ("payment_id", "updated_at"),
    "restaurants": ("restaurant_id", "updated_at"),
    "users": ("user_id", "updated_at"),
}
CHUNK_ROWS = 5_000

# Types PostgreSQL returns as values Arrow stores without conversion.
ARROW_TYPES = {
    "text": pa.string(),
    "character varying": pa.string(),
    "character": pa.string(),
    "smallint": pa.int16(),
    "integer": pa.int32(),
    "bigint": pa.int64(),
    "boolean": pa.bool_(),
    "real": pa.float32(),
    "double precision": pa.float64(),
    "date": pa.date32(),
    "timestamp with time zone": pa.timestamp("us", tz="UTC"),
    "timestamp without time zone": pa.timestamp("us"),
}
# Read these as their exact PostgreSQL text. dbt applies the business types.
TEXT_TYPES = {"uuid", "USER-DEFINED", "json", "jsonb"}


class SourceColumn(NamedTuple):
    name: str
    data_type: str
    precision: int | None
    scale: int | None


def parquet_type(column: SourceColumn) -> tuple[pa.DataType, bool]:
    """Return the Parquet type and whether PostgreSQL should send the value as text."""
    if column.data_type == "numeric":
        if column.precision is not None and column.precision <= 38:
            return pa.decimal128(column.precision, column.scale or 0), False
        # An unconstrained numeric has no fixed scale. Text keeps every digit.
        return pa.string(), True
    if column.data_type in TEXT_TYPES:
        return pa.string(), True
    if column.data_type in ARROW_TYPES:
        return ARROW_TYPES[column.data_type], False
    raise SourceError(f"No Parquet rule for {column.name} ({column.data_type})")


def read_source_columns(
    conn: psycopg.Connection, schema: str, table: str
) -> list[SourceColumn]:
    rows = conn.execute(
        """
        SELECT column_name, data_type, numeric_precision, numeric_scale
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name = %s
        ORDER BY ordinal_position
        """,
        (schema, table),
    ).fetchall()
    return [SourceColumn(*row) for row in rows]


def window_filter(table: str) -> sql.Composed:
    """Half-open UTC window. An update exactly at the end belongs to the next batch."""
    _, updated = WINDOW_TABLES[table]
    return sql.SQL("{updated} >= %(start_utc)s AND {updated} < %(end_utc)s").format(
        updated=sql.Identifier(updated)
    )


def window_query(schema: str, table: str, columns: list[SourceColumn]) -> sql.Composed:
    key, updated = WINDOW_TABLES[table]
    fields = []
    for column in columns:
        name = sql.Identifier(column.name)
        _, as_text = parquet_type(column)
        fields.append(sql.SQL("{}::text AS {}").format(name, name) if as_text else name)
    return sql.SQL(
        "SELECT {fields} FROM {table} WHERE {window} ORDER BY {updated}, {key}"
    ).format(
        fields=sql.SQL(", ").join(fields),
        table=sql.Identifier(schema, table),
        window=window_filter(table),
        updated=sql.Identifier(updated),
        key=sql.Identifier(key),
    )


def count_query(schema: str, table: str) -> sql.Composed:
    return sql.SQL("SELECT count(*) FROM {table} WHERE {window}").format(
        table=sql.Identifier(schema, table), window=window_filter(table)
    )


def begin_snapshot(conn: psycopg.Connection) -> datetime:
    """End the connector's check transaction and start one repeatable-read snapshot.

    Every later query in this transaction sees the same committed rows, so the
    count, the column list and the extracted rows describe the same data.
    """
    conn.commit()
    conn.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
    conn.execute("SET LOCAL statement_timeout = '60s'")
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    started, isolation, read_only = conn.execute(
        "SELECT now(), current_setting('transaction_isolation'),"
        " current_setting('transaction_read_only')"
    ).fetchone()
    if (isolation, read_only) != ("repeatable read", "on"):
        raise SourceError("Expected a read-only repeatable-read snapshot")
    return started


def write_window(
    conn: psycopg.Connection,
    schema: str,
    batch: Batch,
    path: Path,
    chunk_rows: int = CHUNK_ROWS,
) -> dict:
    """Write the batch window to one Parquet file and return reconciliation details."""
    if not conn.read_only:
        raise SourceError("A read-only source connection is required")
    key, updated = WINDOW_TABLES[batch.table]
    started = begin_snapshot(conn)

    columns = read_source_columns(conn, schema, batch.table)
    source_types = {column.name: column.data_type for column in columns}
    if (
        source_types.get(updated) != "timestamp with time zone"
        or key not in source_types
    ):
        raise SourceError(f"{batch.table} needs {key} and a timezone-aware {updated}")
    parquet_types = [parquet_type(column)[0] for column in columns]
    described = [
        {"name": c.name, "source_type": c.data_type, "parquet_type": str(t)}
        for c, t in zip(columns, parquet_types)
    ]
    # Provenance only. Extraction times stay in the manifest so a retry of
    # unchanged rows produces byte-identical Parquet.
    arrow_schema = pa.schema(
        [pa.field(c.name, t) for c, t in zip(columns, parquet_types)],
        metadata={"cdebite.batch": json.dumps(batch.describe(), sort_keys=True)},
    )

    params = {"start_utc": batch.start, "end_utc": batch.end}
    (source_rows,) = conn.execute(count_query(schema, batch.table), params).fetchone()
    rows_written = 0
    with (
        conn.cursor(name="cdebite_batch") as cursor,
        pq.ParquetWriter(path, arrow_schema, compression="snappy") as writer,
    ):
        cursor.execute(window_query(schema, batch.table, columns), params)
        while rows := cursor.fetchmany(chunk_rows):
            arrays = [
                pa.array(values, type=field.type)
                for values, field in zip(zip(*rows), arrow_schema)
            ]
            writer.write_batch(pa.RecordBatch.from_arrays(arrays, schema=arrow_schema))
            rows_written += len(rows)

    if rows_written != source_rows:
        raise SourceError(
            f"Wrote {rows_written} rows but the snapshot counted {source_rows}"
        )
    return {
        "rows": rows_written,
        "source_rows": source_rows,
        "snapshot_started_at": started.isoformat(),
        "order_by": [updated, key],
        "columns": described,
        "schema_sha256": sha256_base64(json.dumps(described).encode()),
    }
