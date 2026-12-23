"""Offline tests for the PostgreSQL source inventory."""

import sqlite3
from contextlib import closing
from unittest.mock import MagicMock, Mock

import pytest

from cdebite.profile_sources import (
    BRIEF_COLUMNS,
    SAMPLE_FIELDS,
    SAMPLE_LIMIT,
    Column,
    compare_columns,
    profile_sample,
    read_columns,
    sample_query,
)


def test_documented_counts():
    # These are the brief's counts. Compare live metadata against this baseline.
    assert {table: len(names) for table, names in BRIEF_COLUMNS.items()} == {
        "couriers": 6,
        "order_items": 8,
        "orders": 16,
        "payments": 10,
        "restaurants": 11,
        "users": 8,
    }


def test_read_columns_uses_only_metadata_and_passes_schema_as_a_value():
    connection = Mock()
    connection.execute.return_value.fetchall.return_value = [
        ("orders", "order_id", "bigint", "NO"),
        ("orders", "promo_code", "text", "YES"),
    ]
    tables = read_columns(connection, "sample_schema")

    connection.execute.assert_called_once()
    sql, params = connection.execute.call_args.args
    assert "FROM information_schema.columns" in sql
    assert "table_schema = %s" in sql
    assert "sample_schema" not in sql
    assert params == ("sample_schema", list(BRIEF_COLUMNS))
    assert tables["orders"] == [
        Column("order_id", "bigint", "NO"),
        Column("promo_code", "text", "YES"),
    ]
    assert tables["users"] == []


def test_equal_count_can_hide_a_replaced_column():
    columns = [Column(name, "text", "YES") for name in BRIEF_COLUMNS["users"]]
    columns[-1] = Column("synthetic_timestamp", "timestamp with time zone", "NO")
    lines = list(compare_columns({"users": columns}))
    assert "users | visible=8 | unlisted=1 | missing=1" in lines
    assert "  Missing 'updated_at'" in lines
    assert (
        "  Unlisted 'synthetic_timestamp' | 'timestamp with time zone' | nullable=NO"
        in lines
    )
    assert "orders | no visible columns" in lines


def test_net_increase_of_two_can_hide_three_unlisted_names():
    columns = [Column(name, "text", "YES") for name in BRIEF_COLUMNS["orders"][:-1]]
    columns.extend(Column(f"synthetic_{i}", "integer", "YES") for i in range(3))
    lines = list(compare_columns({"orders": columns}))
    assert "orders | visible=18 | unlisted=3 | missing=1" in lines
    assert "  Missing 'updated_at'" in lines


def test_order_coordinate_fields_are_visible_but_not_in_the_brief():
    names = (*BRIEF_COLUMNS["orders"], "delivery_latitude", "delivery_longitude")
    columns = [Column(name, "numeric", "YES") for name in names]
    lines = list(compare_columns({"orders": columns}))
    assert "orders | visible=18 | unlisted=2 | missing=0" in lines
    assert "  Unlisted 'delivery_latitude' | 'numeric' | nullable=YES" in lines
    assert "  Unlisted 'delivery_longitude' | 'numeric' | nullable=YES" in lines


def test_order_sample_counts_key_repeats_and_coordinate_presence():
    # Execute the aggregate SQL offline against synthetic rows only.
    with closing(sqlite3.connect(":memory:")) as db:
        db.row_factory = sqlite3.Row
        db.execute(
            "CREATE TABLE orders (order_id, updated_at, delivery_latitude, delivery_longitude)"
        )
        db.executemany(
            "INSERT INTO orders VALUES (?, ?, ?, ?)",
            [
                (1, "t", 0, 0),
                (1, "t", 1, None),
                (1, None, None, 2),
                (None, "t", None, None),
                (None, None, None, None),
            ],
        )
        counts = dict(db.execute(sample_query("main", "orders").as_string()).fetchone())
    assert counts == {
        "sample_rows": 5,
        "null_keys": 2,
        "repeated_keys": 2,
        "null_updated_at": 2,
        "both_present": 1,
        "one_missing": 2,
        "both_missing": 2,
    }


def test_sample_is_bounded_before_aggregation_and_uses_payment_id():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("CREATE TABLE payments (payment_id, order_id, updated_at)")
        query = sample_query("main", "payments").as_string()
        assert db.execute(query).fetchone() == (0, 0, 0, 0)
        db.executemany(
            "INSERT INTO payments VALUES (?, 42, NULL)",
            [(i,) for i in range(SAMPLE_LIMIT + 10)],
        )
        assert db.execute(query).fetchone() == (SAMPLE_LIMIT, 0, 0, SAMPLE_LIMIT)


def test_sample_uses_known_fields_and_quotes_identifiers():
    assert SAMPLE_FIELDS.keys() == BRIEF_COLUMNS.keys()
    for table, (key, timestamp) in SAMPLE_FIELDS.items():
        assert key == BRIEF_COLUMNS[table][0]
        assert timestamp in BRIEF_COLUMNS[table]
        query = sample_query('test"schema', table).as_string()
        assert f'FROM "test""schema"."{table}"' in query
        assert f'AS "null_{timestamp}"' in query
        assert ("delivery_latitude" in query) == (table == "orders")
    with pytest.raises(KeyError):
        sample_query("main", "unrelated")


def test_sample_requires_a_read_only_connection_and_returns_only_counts():
    conn = MagicMock(read_only=False)
    with pytest.raises(ValueError, match="read-only"):
        profile_sample(conn, "main", "couriers")
    conn.cursor.assert_not_called()
    conn.read_only = True
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = {"sample_rows": 0, "null_created_at": 0}
    assert profile_sample(conn, "main", "couriers") == cursor.fetchone.return_value
    cursor.execute.assert_called_once()
