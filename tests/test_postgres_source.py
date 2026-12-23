"""Verify the source client without AWS credentials or live orders."""

import json
import sqlite3
from contextlib import closing
from datetime import UTC, datetime
from unittest.mock import patch

import psycopg
import pytest
from botocore.exceptions import ClientError

from cdebite.profile_postgres import main
from cdebite.profile_sources import order_bounds_query


@pytest.fixture
def source(tmp_path):
    ca = tmp_path / "test-ca.crt"
    ca.touch()
    args = [
        "--profile",
        "test-reader",
        "--region",
        "eu-central-1",
        "--parameter",
        "/test/config",
        "--schema",
        "test_schema",
        "--ca-file",
        str(ca),
        "--orders",
    ]
    with patch("boto3.Session") as aws, patch("psycopg.connect") as connect:
        config = {
            "host": "db.example.invalid",
            "username": "test_user",
            "password": "private-value",
        }
        aws.return_value.client.return_value.get_parameter.return_value = {
            "Parameter": {"Value": json.dumps(config)}
        }
        conn = connect.return_value.__enter__.return_value
        conn.execute.return_value.fetchone.return_value = (1, "on")
        conn.execute.return_value.fetchall.return_value = [
            ("orders", "order_id", "uuid", "NO"),
            ("orders", "updated_at", "timestamp with time zone", "YES"),
        ]
        yield args, aws, connect, conn


def test_order_check_verifies_tls_and_reports_only_aggregates(source, capsys):
    args, aws, connect, conn = source
    cursor = conn.cursor.return_value.__enter__.return_value
    cursor.fetchone.return_value = {
        "visible_rows": 2,
        "null_order_ids": 0,
        "repeated_order_ids": 0,
        "null_updated_at": 0,
        "first_update": datetime(2026, 10, 1, tzinfo=UTC),
        "last_update": datetime(2026, 10, 2, tzinfo=UTC),
    }
    main(args)
    aws.assert_called_once_with(profile_name="test-reader", region_name="eu-central-1")
    aws.return_value.client.assert_called_once_with("ssm")
    aws.return_value.client.return_value.get_parameter.assert_called_once_with(
        Name="/test/config", WithDecryption=True
    )
    assert connect.call_args.kwargs["sslmode"] == "verify-full"
    assert connect.call_args.kwargs["sslrootcert"] == args[-2]
    assert conn.read_only is True
    assert (
        conn.execute.call_args_list[0].args[0]
        == "SELECT 1, current_setting('transaction_read_only')"
    )
    conn.execute.assert_any_call("SET LOCAL statement_timeout = '10s'")
    conn.execute.assert_any_call("SET LOCAL TIME ZONE 'UTC'")
    assert 'FROM "test_schema"."orders"' in cursor.execute.call_args.args[0].as_string()
    connect.return_value.__exit__.assert_called_once()
    text = capsys.readouterr().out
    assert "visible_rows=2" in text
    assert "last_update=2026-10-02T00:00:00+00:00" in text
    assert all(
        value not in text
        for value in ("private-value", "db.example.invalid", "test_user")
    )


def test_missing_ca_stops_before_parameter_lookup(source):
    args, aws, connect, _ = source
    args[-2] += ".absent"
    with pytest.raises(SystemExit, match="CA missing"):
        main(args)
    aws.assert_not_called()
    connect.assert_not_called()


def test_read_only_guard_stops_before_reading_application_metadata(source):
    args, _, connect, conn = source
    conn.execute.return_value.fetchone.return_value = (1, "off")
    with pytest.raises(SystemExit, match="Read-only query failed"):
        main(args)
    conn.execute.assert_called_once()
    conn.cursor.assert_not_called()
    connect.return_value.__exit__.assert_called_once()


def test_source_errors_hide_sensitive_details(source):
    args, aws, connect, _ = source
    connect.side_effect = psycopg.OperationalError(
        "certificate failed for private-value"
    )
    with pytest.raises(SystemExit) as exc:
        main(args)
    assert (
        str(exc.value)
        == "PostgreSQL connection failed: Certificate verification failed"
    )
    aws.return_value.client.return_value.get_parameter.side_effect = ClientError(
        {"Error": {"Code": "AccessDeniedException", "Message": "private-value"}},
        "GetParameter",
    )
    with pytest.raises(SystemExit) as exc:
        main(args)
    assert str(exc.value) == "AWS SSM failed: AccessDeniedException"


def test_unsupported_update_type_stops_before_aggregating(source):
    args, _, _, conn = source
    conn.execute.return_value.fetchall.return_value[-1] = (
        "orders",
        "updated_at",
        "text",
        "YES",
    )
    with pytest.raises(SystemExit, match="timestamp conversion rule"):
        main(args)
    conn.cursor.assert_not_called()


def test_order_query_covers_all_rows_and_handles_empty_and_null_values():
    with closing(sqlite3.connect(":memory:")) as db:
        db.execute("create table orders (order_id text, updated_at text)")
        sql = order_bounds_query("main").as_string()
        assert db.execute(sql).fetchone() == (0, 0, 0, 0, None, None)
        db.executemany(
            "insert into orders values (?, '2026-10-02')",
            [(f"synthetic-{i}",) for i in range(1000)],
        )
        db.executemany(
            "insert into orders values (?, ?)",
            [("synthetic-0", "2026-10-03"), (None, None), ("new", "2026-10-01")],
        )
        assert db.execute(sql).fetchone() == (1003, 1, 1, 1, "2026-10-01", "2026-10-03")
    assert (
        'FROM "test""source"."orders"' in order_bounds_query('test"source').as_string()
    )
