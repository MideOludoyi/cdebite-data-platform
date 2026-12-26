"""Check loading a committed orders batch into Redshift without AWS access."""

import json
import re
from datetime import UTC, datetime
from unittest.mock import patch

import pyarrow as pa
import pytest
from fakes import FakeS3

from cdebite.lake_batch import Batch, BatchConflict, publish_batch
from cdebite.load_redshift import main
from cdebite.postgres_batch import ARROW_TYPES
from cdebite.redshift_data import Warehouse, WarehouseError
from cdebite.redshift_load import (
    copy_manifest_key,
    landing_tables,
    literal,
    load_batch,
    redshift_type,
    stage_table,
)

BATCH = Batch(
    "supabase",
    "orders",
    datetime(2026, 10, 1, tzinfo=UTC),
    datetime(2026, 11, 2, tzinfo=UTC),
    revision=1,
)
WAREHOUSE = Warehouse("test-workgroup", "test-db", "arn:test:secret")
PARQUET = b"synthetic parquet bytes"


class FakeWarehouse:
    """Answer the loader's queries and remember what a committed merge wrote."""

    def __init__(self, staged_rows):
        self.staged_rows = staged_rows
        self.ledger = []
        self.landing_rows = 0
        self.batches = []

    def batch_execute_statement(self, *, Sqls, **request):
        self.batches.append(Sqls)
        for sql in Sqls:
            if sql.startswith("insert into audit.batch_loads"):
                sha = re.search(r"'([A-Za-z0-9+/]{43}=)'", sql).group(1)
                self.ledger = [(sha, self.staged_rows)]
                self.landing_rows = self.staged_rows
        return {"Id": str(len(self.batches) - 1)}

    def describe_statement(self, Id):
        statements = self.batches[int(Id)]
        return {
            "Status": "FINISHED",
            "SubStatements": [{"Id": f"{Id}:{n}"} for n in range(len(statements))],
        }

    def get_statement_result(self, Id, NextToken=None):
        batch, index = map(int, Id.split(":"))
        sql = self.batches[batch][index]
        if "from audit.batch_loads" in sql:
            rows = self.ledger
        elif "from landing.orders" in sql:
            rows = [(self.landing_rows,)]
        else:
            rows = [(self.staged_rows,)]
        return {
            "Records": [
                [
                    {"stringValue": v} if isinstance(v, str) else {"longValue": v}
                    for v in row
                ]
                for row in rows
            ]
        }


@pytest.fixture
def lake(tmp_path):
    """A lake holding one committed three-row batch."""
    s3 = FakeS3()
    part = tmp_path / "part.parquet"
    part.write_bytes(PARQUET)
    publish_batch(s3, "lake", BATCH, [part], {"rows": 3})
    return s3


def test_first_load_copies_stages_reconciles_and_merges(lake):
    warehouse = FakeWarehouse(staged_rows=3)
    result = load_batch(lake, "lake", warehouse, WAREHOUSE, BATCH)
    assert result == {
        "status": "loaded",
        "manifest_rows": 3,
        "staged_rows": 3,
        "landing_rows": 3,
    }

    load_file = f"load/supabase/orders/batch_id={BATCH.batch_id}/part-00000.parquet"
    assert lake.objects[load_file] == PARQUET
    assert json.loads(lake.objects[copy_manifest_key(BATCH)]) == {
        "entries": [
            {
                "url": f"s3://lake/{load_file}",
                "mandatory": True,
                "meta": {"content_length": len(PARQUET)},
            }
        ]
    }

    _, stage, merge, _ = warehouse.batches
    assert stage[2] == (
        f"copy {stage_table(BATCH)} from 's3://lake/{copy_manifest_key(BATCH)}' "
        "iam_role default format as parquet manifest"
    )
    assert merge[0] == "lock audit.batch_loads, landing.orders"
    assert "'2026-10-01 00:00:00', '2026-11-02 00:00:00', 1" in merge[4]
    assert merge[-1] == f"drop table {stage_table(BATCH)}"


def test_retry_reuses_the_ledger_without_copying_again(lake):
    warehouse = FakeWarehouse(staged_rows=3)
    load_batch(lake, "lake", warehouse, WAREHOUSE, BATCH)
    writes = list(lake.writes)

    again = load_batch(lake, "lake", warehouse, WAREHOUSE, BATCH)
    assert again == {
        "status": "reused",
        "manifest_rows": 3,
        "staged_rows": None,
        "landing_rows": 3,
    }
    assert lake.writes == writes
    assert len(warehouse.batches) == 5


def test_count_mismatch_stops_before_merging(lake):
    warehouse = FakeWarehouse(staged_rows=2)
    with pytest.raises(WarehouseError, match="Nothing was merged"):
        load_batch(lake, "lake", warehouse, WAREHOUSE, BATCH)
    assert len(warehouse.batches) == 2
    assert warehouse.ledger == []


def test_incomplete_or_conflicting_batches_never_load(lake):
    empty = FakeWarehouse(staged_rows=3)
    with pytest.raises(BatchConflict, match="no committed manifest"):
        load_batch(FakeS3(), "lake", empty, WAREHOUSE, BATCH)
    assert empty.batches == []

    changed = FakeWarehouse(staged_rows=3)
    changed.ledger = [("A" * 43 + "=", 3)]
    with pytest.raises(BatchConflict, match="different manifest"):
        load_batch(lake, "lake", changed, WAREHOUSE, BATCH)

    with pytest.raises(ValueError, match="quote"):
        literal("it's")


def test_command_prints_reconciled_counts(lake, capsys):
    warehouse = FakeWarehouse(staged_rows=3)
    clients = {"s3": lake, "redshift-data": warehouse}
    argv = [
        *("--table", "orders", "--start", "2026-10-01T00:00:00Z"),
        *("--end", "2026-11-02T00:00:00Z", "--bucket", "lake"),
        *("--workgroup", "wg", "--database", "db", "--secret-arn", "arn"),
    ]
    with patch("cdebite.load_redshift.boto3.Session") as session:
        session.return_value.client.side_effect = clients.get
        main(argv)
    assert capsys.readouterr().out == (
        f"status=loaded | batch_id={BATCH.batch_id} | manifest_rows=3 "
        "| staged_rows=3 | landing_rows=3\n"
    )


COLUMNS = [
    {"name": "user_id", "source_type": "uuid", "parquet_type": "string"},
    {"name": "email", "source_type": "text", "parquet_type": "string"},
    {"name": "balance", "source_type": "numeric", "parquet_type": "decimal128(10, 2)"},
    {"name": "is_active", "source_type": "boolean", "parquet_type": "bool"},
    {
        "name": "created_at",
        "source_type": "timestamp with time zone",
        "parquet_type": "timestamp[us, tz=UTC]",
    },
]


def test_landing_tables_follow_the_recorded_schema():
    template, landing = landing_tables("users", COLUMNS)

    fields = (
        '"user_id" varchar(36), "email" varchar(4096), "balance" decimal(10, 2), '
        '"is_active" boolean, "created_at" timestamp'
    )
    assert template == f"create table if not exists copy_stage.users ({fields})"
    assert landing == (
        f"create table if not exists landing.users ({fields}, "
        "_batch_id varchar(64) not null, _loaded_at timestamp not null)"
    )


def test_every_type_the_extractor_writes_has_a_redshift_type():
    written = {*ARROW_TYPES.values(), pa.decimal128(9, 6)}
    for arrow_type in written:
        column = {"name": "c", "source_type": "x", "parquet_type": str(arrow_type)}
        assert redshift_type(column)


@pytest.mark.parametrize(
    ("table", "column", "message"),
    [
        ("users", {"name": "c", "source_type": "x", "parquet_type": "binary"}, "No"),
        (
            "users",
            {"name": "bad name", "source_type": "x", "parquet_type": "bool"},
            "Unsafe",
        ),
        (
            "users;drop",
            {"name": "c", "source_type": "x", "parquet_type": "bool"},
            "Unsafe",
        ),
    ],
)
def test_unknown_types_and_unsafe_names_are_refused(table, column, message):
    with pytest.raises(ValueError, match=message):
        landing_tables(table, [column])


def test_a_manifest_with_columns_creates_its_tables_before_loading(tmp_path):
    s3 = FakeS3()
    part = tmp_path / "part.parquet"
    part.write_bytes(PARQUET)
    publish_batch(s3, "lake", BATCH, [part], {"rows": 3, "columns": COLUMNS[:1]})
    warehouse = FakeWarehouse(staged_rows=3)

    load_batch(s3, "lake", warehouse, WAREHOUSE, BATCH)

    tables, ledger, *_ = warehouse.batches
    assert tables == landing_tables("orders", COLUMNS[:1])
    assert "from audit.batch_loads" in ledger[0]
