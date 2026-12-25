"""Check warehouse SQL files and the Data API client without AWS access."""

import re
from pathlib import Path
from unittest.mock import patch

import pytest

from cdebite.apply_sql import main
from cdebite.redshift_data import (
    Warehouse,
    WarehouseError,
    fetch,
    run,
    split_statements,
)

ORDERS_SQL = Path(__file__).parents[1] / "warehouse/sql/001_orders_landing.sql"
WAREHOUSE = Warehouse("test-workgroup", "test-db", "arn:test:secret")

# Column order and types observed in the first committed orders batch.
PARQUET_ORDER_COLUMNS = [
    ("order_id", "varchar(36)"),
    ("user_id", "varchar(36)"),
    ("restaurant_id", "varchar(36)"),
    ("delivery_latitude", "decimal(9, 6)"),
    ("delivery_longitude", "decimal(9, 6)"),
    ("courier_id", "varchar(36)"),
    ("promo_code", "varchar(256)"),
    ("order_status", "varchar(256)"),
    ("subtotal_amount", "decimal(10, 2)"),
    ("delivery_fee", "decimal(10, 2)"),
    ("discount_amount", "decimal(10, 2)"),
    ("total_amount", "decimal(10, 2)"),
    ("placed_at", "timestamp"),
    ("preparing_at", "timestamp"),
    ("picked_up_at", "timestamp"),
    ("delivered_at", "timestamp"),
    ("cancelled_at", "timestamp"),
    ("updated_at", "timestamp"),
]


class FakeDataAPI:
    """Replay scripted statuses and result pages the way the Data API returns them."""

    def __init__(self, statuses=("FINISHED",), error=None, pages=()):
        self.statuses = list(statuses)
        self.error = error
        self.pages = list(pages)
        self.batches = []
        self.cancelled = []

    def batch_execute_statement(self, **request):
        self.batches.append(request)
        return {"Id": f"batch-{len(self.batches)}"}

    def describe_statement(self, Id):
        state = self.statuses.pop(0) if len(self.statuses) > 1 else self.statuses[0]
        return {"Status": state, "Error": self.error, "SubStatements": [{"Id": Id}]}

    def cancel_statement(self, Id):
        self.cancelled.append(Id)

    def get_statement_result(self, Id, NextToken=None):
        return self.pages.pop(0)


def columns_of(statement):
    return [
        (name, kind)
        for name, kind in re.findall(r"^\s+(\w+) (.+?),?$", statement, re.MULTILINE)
        if name != "primary"
    ]


def test_split_keeps_multiline_statements_and_drops_comment_lines():
    text = (
        "-- note;\ncreate schema a;\ncreate table b (\n    x int -- y; z\n);\nselect 1"
    )
    assert split_statements(text) == [
        "create schema a",
        "create table b (\n    x int -- y; z\n)",
        "select 1",
    ]


def test_orders_stage_matches_the_parquet_and_landing_adds_batch_columns():
    statements = split_statements(ORDERS_SQL.read_text())
    assert len(statements) == 6
    stage, landing = (
        next(s for s in statements if s.startswith(f"create table if not exists {t}"))
        for t in ("copy_stage.orders", "landing.orders")
    )
    assert columns_of(stage) == PARQUET_ORDER_COLUMNS
    assert columns_of(landing)[:18] == PARQUET_ORDER_COLUMNS
    assert [name for name, _ in columns_of(landing)[18:]] == ["_batch_id", "_loaded_at"]


def test_run_waits_for_a_final_state_and_sends_one_batch():
    client = FakeDataAPI(statuses=("SUBMITTED", "STARTED", "FINISHED"))
    described = run(client, WAREHOUSE, ["select 1"], "check", poll_seconds=0)
    assert described["Status"] == "FINISHED"
    assert client.batches == [
        {
            "WorkgroupName": "test-workgroup",
            "Database": "test-db",
            "SecretArn": "arn:test:secret",
            "Sqls": ["select 1"],
            "StatementName": "check",
        }
    ]


def test_run_reports_failures_and_cancels_after_the_timeout():
    failed = FakeDataAPI(statuses=("FAILED",), error="relation does not exist")
    with pytest.raises(WarehouseError, match="check failed: relation does not exist"):
        run(failed, WAREHOUSE, ["select 1"], "check")

    stuck = FakeDataAPI(statuses=("STARTED",))
    with pytest.raises(WarehouseError, match="did not finish"):
        run(stuck, WAREHOUSE, ["select 1"], "check", poll_seconds=0, timeout_seconds=0)
    assert stuck.cancelled == ["batch-1"]


def test_fetch_reads_every_page_and_keeps_nulls():
    client = FakeDataAPI(
        pages=[
            {
                "Records": [[{"stringValue": "landing"}, {"longValue": 20}]],
                "NextToken": "t",
            },
            {"Records": [[{"isNull": True}, {"longValue": 3}]]},
        ]
    )
    described = {"SubStatements": [{"Id": "batch-1:1"}]}
    assert fetch(client, described) == [["landing", 20], [None, 3]]


def test_apply_runs_the_file_in_one_batch_then_lists_tables(tmp_path, capsys):
    sql_file = tmp_path / "001_test.sql"
    sql_file.write_text("create schema if not exists a;\ncreate table a.t (x int);\n")
    client = FakeDataAPI(
        pages=[
            {
                "Records": [
                    [{"stringValue": "a"}, {"stringValue": "t"}, {"longValue": 1}]
                ]
            }
        ]
    )
    argv = [
        str(sql_file),
        "--workgroup",
        "wg",
        "--database",
        "db",
        "--secret-arn",
        "arn",
    ]
    with patch("cdebite.apply_sql.boto3.Session") as session:
        session.return_value.client.return_value = client
        main(argv)

    assert client.batches[0]["Sqls"] == [
        "create schema if not exists a",
        "create table a.t (x int)",
    ]
    assert client.batches[0]["StatementName"] == "apply-001_test"
    assert (
        capsys.readouterr().out
        == "applied=001_test.sql | statements=2\na.t | columns=1\n"
    )
