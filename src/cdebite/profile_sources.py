"""Check CDEBite metadata, bounded samples and order extraction bounds."""

from collections.abc import Iterator
from datetime import datetime
from typing import NamedTuple

import psycopg
from psycopg import sql
from psycopg.rows import dict_row

# Keep the original field list independent of the database being checked.
BRIEF_COLUMNS = {
    "couriers": (
        "courier_id",
        "full_name",
        "phone_number",
        "city",
        "vehicle_type",
        "created_at",
    ),
    "order_items": (
        "order_item_id",
        "order_id",
        "item_name",
        "item_category",
        "quantity",
        "unit_price",
        "line_total",
        "created_at",
    ),
    "orders": (
        "order_id",
        "user_id",
        "restaurant_id",
        "courier_id",
        "promo_code",
        "order_status",
        "subtotal_amount",
        "delivery_fee",
        "discount_amount",
        "total_amount",
        "placed_at",
        "preparing_at",
        "picked_up_at",
        "delivered_at",
        "cancelled_at",
        "updated_at",
    ),
    "payments": (
        "payment_id",
        "order_id",
        "payment_method",
        "payment_status",
        "amount",
        "currency",
        "provider_txn_ref",
        "attempt_number",
        "created_at",
        "updated_at",
    ),
    "restaurants": (
        "restaurant_id",
        "restaurant_name",
        "cuisine_type",
        "city",
        "street_address",
        "latitude",
        "longitude",
        "avg_prep_time_mins",
        "is_active",
        "created_at",
        "updated_at",
    ),
    "users": (
        "user_id",
        "full_name",
        "email",
        "phone_number",
        "city",
        "signup_at",
        "account_status",
        "updated_at",
    ),
}


# Use the key at each table's own grain. Several payments can share an order.
SAMPLE_FIELDS = {
    "couriers": ("courier_id", "created_at"),
    "order_items": ("order_item_id", "created_at"),
    "orders": ("order_id", "updated_at"),
    "payments": ("payment_id", "updated_at"),
    "restaurants": ("restaurant_id", "updated_at"),
    "users": ("user_id", "updated_at"),
}
SAMPLE_LIMIT = 1_000


class Column(NamedTuple):
    name: str
    data_type: str
    nullable: str


def read_columns(conn: psycopg.Connection, schema: str) -> dict[str, list[Column]]:
    """Read names, types and nullability for the six source tables in one schema."""
    rows = conn.execute(
        """
        SELECT table_name, column_name, data_type, is_nullable
        FROM information_schema.columns
        WHERE table_schema = %s AND table_name::text = ANY(%s)
        ORDER BY table_name, ordinal_position
        """,
        (schema, list(BRIEF_COLUMNS)),
    ).fetchall()
    tables = {name: [] for name in BRIEF_COLUMNS}
    for table, name, data_type, nullable in rows:
        tables[table].append(Column(name, data_type, nullable))
    return tables


def compare_columns(tables: dict[str, list[Column]]) -> Iterator[str]:
    """Compare exact names in both directions, including equal-size tables."""
    for table, expected in BRIEF_COLUMNS.items():
        columns = tables.get(table, [])
        if not columns:
            yield f"{table} | no visible columns"
            continue

        actual = {column.name for column in columns}
        extra = [c for c in columns if c.name not in expected]
        missing = [name for name in expected if name not in actual]
        yield (
            f"{table} | visible={len(columns)} | unlisted={len(extra)} "
            f"| missing={len(missing)}"
        )
        for c in extra:
            yield f"  Unlisted {c.name!r} | {c.data_type!r} | nullable={c.nullable}"
        for name in missing:
            yield f"  Missing {name!r}"


def sample_query(schema: str, table: str) -> sql.Composed:
    """Limit the rows before counting. Only aggregate counts leave PostgreSQL."""
    key, timestamp = SAMPLE_FIELDS[table]
    presence = counts = sql.SQL("")
    if table == "orders":
        presence = sql.SQL("""
                , delivery_latitude IS NOT NULL AS has_lat
                , delivery_longitude IS NOT NULL AS has_lon
        """)
        counts = sql.SQL("""
            , count(*) FILTER (WHERE has_lat AND has_lon) AS both_present
            , count(*) FILTER (WHERE has_lat <> has_lon) AS one_missing
            , count(*) FILTER (WHERE NOT has_lat AND NOT has_lon) AS both_missing
        """)

    return sql.SQL("""
        WITH sample AS (
            SELECT {key} AS source_key, {timestamp} AS source_time
                {presence}
            FROM {source}
            LIMIT {limit}
        )
        SELECT count(*) AS sample_rows,
               count(*) - count(source_key) AS null_keys,
               count(source_key) - count(DISTINCT source_key) AS repeated_keys,
               count(*) - count(source_time) AS {null_time}
               {counts}
        FROM sample
    """).format(
        key=sql.Identifier(key),
        timestamp=sql.Identifier(timestamp),
        presence=presence,
        source=sql.Identifier(schema, table),
        limit=sql.Literal(SAMPLE_LIMIT),
        null_time=sql.Identifier(f"null_{timestamp}"),
        counts=counts,
    )


def profile_sample(conn: psycopg.Connection, schema: str, table: str) -> dict[str, int]:
    """Count missing values and extra occurrences of non-null keys in one sample."""
    if not conn.read_only:
        raise ValueError("A read-only source connection is required")
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sample_query(schema, table))
        counts = cursor.fetchone()
    if counts is None:
        raise ValueError("Expected one aggregate row")
    return counts


def order_bounds_query(schema: str) -> sql.Composed:
    """Measure all visible orders in one statement, returning one aggregate row."""
    return sql.SQL("""
        SELECT count(*) AS visible_rows,
               count(*) - count(order_id) AS null_order_ids,
               count(order_id) - count(DISTINCT order_id) AS repeated_order_ids,
               count(*) - count(updated_at) AS null_updated_at,
               min(updated_at) AS first_update,
               max(updated_at) AS last_update
        FROM {orders}
    """).format(orders=sql.Identifier(schema, "orders"))


def profile_orders(
    conn: psycopg.Connection, schema: str
) -> dict[str, int | datetime | None]:
    """Report the observed timestamp range without advancing a checkpoint."""
    if not conn.read_only:
        raise ValueError("A read-only source connection is required")
    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(order_bounds_query(schema))
        result = cursor.fetchone()
    if result is None:
        raise ValueError("Expected one aggregate row")
    return result
