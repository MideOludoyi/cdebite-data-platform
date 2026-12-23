"""Check the PostgreSQL connection and profile the selected source schema."""

import argparse
import json
from datetime import datetime
from pathlib import Path

import psycopg

from cdebite.postgres_source import (
    PostgresSource,
    SourceError,
    open_source,
    safe_reason,
)
from cdebite.profile_sources import (
    SAMPLE_FIELDS,
    SAMPLE_LIMIT,
    compare_columns,
    profile_orders,
    profile_sample,
    read_columns,
)


def inspect_tables(conn):
    """Match the six expected names without selecting any application rows."""
    rows = conn.execute(
        """
        WITH expected(name) AS (
            VALUES ('users'), ('restaurants'), ('orders'),
                   ('order_items'), ('payments'), ('couriers')
        )
        SELECT e.name, t.table_schema, t.table_name, count(c.column_name)
        FROM expected AS e
        LEFT JOIN information_schema.tables AS t
          ON lower(t.table_name) = e.name
         AND t.table_type = 'BASE TABLE'
         AND t.table_schema NOT IN ('auth', 'storage', 'pg_catalog', 'information_schema')
        LEFT JOIN information_schema.columns AS c
          ON c.table_catalog = t.table_catalog
         AND c.table_schema = t.table_schema
         AND c.table_name = t.table_name
        GROUP BY e.name, t.table_schema, t.table_name
        ORDER BY e.name, t.table_schema, t.table_name
        """
    ).fetchall()

    found = set()
    ambiguous = set()
    for expected, schema, name, column_count in rows:
        if name is None:
            print(f"{expected}: no visible match")
            continue
        if expected in found:
            ambiguous.add(expected)
        found.add(expected)
        # Keep unusual identifiers on a single output line.
        label = json.dumps(f"{schema}.{name}")
        print(f"{label}: {column_count} visible columns")
    print(f"Expected names matched: {len(found)}/6")
    if ambiguous:
        print("Multiple matches:", ", ".join(sorted(ambiguous)))


def inspect_columns(conn, schema):
    """Display the metadata first, followed by a compact comparison for review."""
    tables = read_columns(conn, schema)
    for table, columns in tables.items():
        print(f"\n{table}")
        for column in columns:
            print(
                f"  {column.name!r} | {column.data_type!r} | nullable={column.nullable}"
            )
    print("\nColumn comparison")
    for line in compare_columns(tables):
        print(line)


def inspect_orders(conn, schema):
    """Print aggregate extraction bounds without exposing identifiers or order values."""
    columns = {c.name: c.data_type for c in read_columns(conn, schema)["orders"]}
    if not {"order_id", "updated_at"} <= columns.keys():
        raise SourceError("Orders check failed: required fields are not visible")
    print("Orders profile")
    print(
        f"order_id_type={columns['order_id']} | updated_at_type={columns['updated_at']}"
    )
    if columns["updated_at"] not in {
        "timestamp with time zone",
        "timestamp without time zone",
    }:
        raise SourceError(
            "Orders check failed: updated_at needs a timestamp conversion rule"
        )
    conn.execute("SET LOCAL TIME ZONE 'UTC'")
    result = profile_orders(conn, schema)
    bounds = []
    for field in ("first_update", "last_update"):
        value = result[field]
        if value is not None and not isinstance(value, datetime):
            raise SourceError("Orders check failed: unexpected timestamp type")
        bounds.append(f"{field}={value.isoformat() if value is not None else 'none'}")
    print(
        f"visible_rows={result['visible_rows']} | null_order_ids={result['null_order_ids']} "
        f"| repeated_order_ids={result['repeated_order_ids']} | null_updated_at={result['null_updated_at']}"
    )
    print(" | ".join(bounds))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, help="AWS source profile")
    parser.add_argument(
        "--region", required=True, help="AWS region of the source parameter"
    )
    parser.add_argument(
        "--parameter",
        required=True,
        help="SSM parameter name containing the source login",
    )
    parser.add_argument(
        "--schema", required=True, help="Application schema in the source database"
    )
    parser.add_argument(
        "--ca-file",
        required=True,
        type=Path,
        help="Path to the trusted PostgreSQL root CA",
    )
    parser.add_argument(
        "--tables",
        action="store_true",
        help="Check the six expected table names and count visible columns.",
    )
    parser.add_argument(
        "--columns",
        action="store_true",
        help="Show visible column metadata and compare names with the project brief.",
    )
    parser.add_argument(
        "--sample",
        action="store_true",
        help="Check keys, timestamps and coordinate coverage using bounded counts.",
    )
    parser.add_argument(
        "--orders",
        action="store_true",
        help="Count visible order keys and report the update time range.",
    )
    args = parser.parse_args(argv)
    source = PostgresSource(
        profile=args.profile,
        region=args.region,
        parameter=args.parameter,
        schema=args.schema,
        ca_file=args.ca_file,
    )

    stage = "PostgreSQL connection"
    try:
        with open_source(source) as (conn, check):
            print("Connection check:", check)
            if args.tables:
                stage = "Table discovery"
                inspect_tables(conn)
            if args.columns:
                stage = "Column discovery"
                inspect_columns(conn, source.schema)
            if args.sample or args.orders:
                stage = "Query setup"
                conn.execute("SET LOCAL statement_timeout = '10s'")
            if args.sample:
                print(
                    f"\nSample checks (up to {SAMPLE_LIMIT:,} visible rows per table)"
                )
                for table in SAMPLE_FIELDS:
                    stage = f"Sample check for {table}"
                    counts = profile_sample(conn, source.schema, table)
                    print(table, *(f"{k}={v}" for k, v in counts.items()), sep=" | ")
            if args.orders:
                stage = "Orders check"
                inspect_orders(conn, source.schema)
    except SourceError as error:
        raise SystemExit(str(error)) from None
    except (
        psycopg.Error,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
    ) as error:
        raise SystemExit(f"{stage} failed: {safe_reason(error)}") from None


if __name__ == "__main__":
    main()
