"""Check order batch extraction, publication and retries without live services."""

import io
import json
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal
from unittest.mock import patch

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError

from cdebite.extract_postgres import main
from cdebite.lake_batch import (
    Batch,
    BatchConflict,
    publish_batch,
    read_manifest,
    sha256_base64,
    verify_files,
)
from cdebite.postgres_batch import (
    SourceColumn,
    parquet_type,
    window_query,
    write_window,
)
from cdebite.postgres_source import SourceError

START = datetime(2026, 10, 1, tzinfo=UTC)
END = datetime(2026, 11, 2, tzinfo=UTC)


class FakeS3:
    """Store objects in memory and honour If-None-Match the way S3 does."""

    def __init__(self, fail_on=None):
        self.objects = {}
        self.writes = []
        self.fail_on = fail_on

    def put_object(self, *, Bucket, Key, Body, ChecksumSHA256, IfNoneMatch):
        assert IfNoneMatch == "*"
        # S3 rejects an upload whose bytes do not match the supplied checksum.
        assert ChecksumSHA256 == sha256_base64(Body)
        if Key == self.fail_on:
            self.fail_on = None
            raise ConnectionError("simulated interruption")
        if Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = Body
        self.writes.append(Key)

    def head_object(self, *, Bucket, Key, ChecksumMode):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        body = self.objects[Key]
        return {"ContentLength": len(body), "ChecksumSHA256": sha256_base64(body)}

    def get_object(self, *, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def list_objects_v2(self, *, Bucket, Prefix, MaxKeys):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))[:MaxKeys]
        return {"Contents": [{"Key": k} for k in keys]}


@pytest.fixture
def batch():
    return Batch("supabase", "orders", START, END, revision=1)


@pytest.fixture
def part(tmp_path):
    path = tmp_path / "part.parquet"
    path.write_bytes(b"synthetic parquet bytes")
    return path


def test_batch_identity_is_stable_and_utc_only(batch):
    assert batch.batch_id == "20261001T000000Z_20261102T000000Z_r1"
    assert batch.data_prefix.startswith("raw/supabase/orders/batch_id=")
    assert batch.manifest_key.startswith("manifests/ingestion/supabase/orders/")
    lisbon_winter = timezone(timedelta(hours=1))
    for start, end, revision in (
        (START.replace(tzinfo=None), END, 1),
        (START.replace(tzinfo=lisbon_winter), END, 1),
        (END, START, 1),
        (START, END, 0),
    ):
        with pytest.raises(ValueError):
            Batch("supabase", "orders", start, end, revision)


def test_manifest_is_written_last_and_a_retry_reuses_it(batch, part):
    s3 = FakeS3()
    first, committed = publish_batch(s3, "lake", batch, [part], {"rows": 2})
    assert committed
    assert s3.writes == [first["files"][0]["key"], batch.manifest_key]

    again, committed = publish_batch(s3, "lake", batch, [part], {"rows": 2, "run": 2})
    assert not committed
    assert again == first
    assert len(s3.objects) == 2


def test_interrupted_batch_stays_incomplete_until_a_retry(batch, part):
    s3 = FakeS3(fail_on=batch.manifest_key)
    with pytest.raises(ConnectionError):
        publish_batch(s3, "lake", batch, [part], {"rows": 2})
    assert read_manifest(s3, "lake", batch) is None

    manifest, committed = publish_batch(s3, "lake", batch, [part], {"rows": 2})
    assert committed
    assert read_manifest(s3, "lake", batch) == manifest
    verify_files(s3, "lake", manifest)


def test_changed_data_for_the_same_batch_is_a_conflict(batch, part, tmp_path):
    s3 = FakeS3()
    first, _ = publish_batch(s3, "lake", batch, [part], {"rows": 2})
    changed = tmp_path / "changed.parquet"
    changed.write_bytes(b"different parquet bytes")
    with pytest.raises(BatchConflict, match="new revision"):
        publish_batch(s3, "lake", batch, [changed], {"rows": 2})
    assert read_manifest(s3, "lake", batch) == first

    s3.objects[first["files"][0]["key"]] = b"replaced"
    with pytest.raises(BatchConflict, match="no longer matches"):
        verify_files(s3, "lake", first)


ORDER_COLUMNS = [
    ("order_id", "uuid", None, None),
    ("order_status", "USER-DEFINED", None, None),
    ("total_amount", "numeric", 10, 2),
    ("delivery_latitude", "numeric", None, None),
    ("updated_at", "timestamp with time zone", None, None),
]


def synthetic_orders(count):
    """Rows as PostgreSQL returns them after the extractor's text casts."""
    return [
        (
            f"00000000-0000-4000-8000-{n:012d}",
            "delivered",
            Decimal(f"{n}.50"),
            "10.1234567890123",
            START + timedelta(hours=n),
        )
        for n in range(count)
    ]


class FakeCursor:
    def __init__(self, rows):
        self.rows = list(rows)

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params):
        self.query = query.as_string()
        self.params = params

    def fetchmany(self, size):
        chunk, self.rows = self.rows[:size], self.rows[size:]
        return chunk


class FakeSource:
    """Answer the extractor's snapshot, metadata, count and cursor queries."""

    read_only = True
    isolation_level = None

    def __init__(self, rows, count=None, isolation="repeatable read"):
        self.cursor_rows = rows
        self.count = len(rows) if count is None else count
        self.isolation = isolation
        self.committed = False

    def commit(self):
        self.committed = True

    def execute(self, query, params=None):
        text = query if isinstance(query, str) else query.as_string()
        if "current_setting" in text:
            row = (END, self.isolation, "on")
        elif "information_schema" in text:
            return Result(rows=ORDER_COLUMNS)
        elif "count(*)" in text:
            row = (self.count,)
        else:
            row = None
        return Result(row=row)

    def cursor(self, name):
        assert self.isolation_level == psycopg.IsolationLevel.REPEATABLE_READ
        self.named_cursor = FakeCursor(self.cursor_rows)
        return self.named_cursor


class Result:
    def __init__(self, row=None, rows=()):
        self.row, self.rows = row, rows

    def fetchone(self):
        return self.row

    def fetchall(self):
        return self.rows


def test_parquet_types_follow_the_source_declarations():
    assert parquet_type(SourceColumn("a", "numeric", 10, 2)) == (
        pa.decimal128(10, 2),
        False,
    )
    assert parquet_type(SourceColumn("a", "numeric", None, None)) == (pa.string(), True)
    assert parquet_type(SourceColumn("a", "uuid", None, None)) == (pa.string(), True)
    with pytest.raises(SourceError, match="No Parquet rule"):
        parquet_type(SourceColumn("a", "bytea", None, None))


def test_window_query_is_half_open_and_ordered_by_key():
    columns = [SourceColumn(*column) for column in ORDER_COLUMNS]
    query = window_query("app", "orders", columns).as_string()
    assert '"order_id"::text AS "order_id"' in query
    assert '"updated_at" >= %(start_utc)s AND "updated_at" < %(end_utc)s' in query
    assert query.endswith('ORDER BY "updated_at", "order_id"')


def test_window_is_streamed_in_chunks_and_reconciled(batch, tmp_path):
    rows = synthetic_orders(5)
    source = FakeSource(rows)
    path = tmp_path / "orders.parquet"
    details = write_window(source, "app", batch, path, chunk_rows=2)

    assert source.committed
    assert source.named_cursor.params == {"start_utc": START, "end_utc": END}
    assert (details["rows"], details["source_rows"]) == (5, 5)
    parquet = pq.ParquetFile(path)
    assert parquet.metadata.num_row_groups == 3
    table = parquet.read()
    assert table.schema.field("total_amount").type == pa.decimal128(10, 2)
    assert table.schema.field("updated_at").type == pa.timestamp("us", tz="UTC")
    assert table.column("order_id").to_pylist() == [row[0] for row in rows]
    assert table.column("delivery_latitude")[0].as_py() == "10.1234567890123"
    assert b"cdebite.batch" in table.schema.metadata

    # Unchanged rows must give identical bytes so a retry can reuse the upload.
    again = tmp_path / "again.parquet"
    write_window(FakeSource(rows), "app", batch, again, chunk_rows=2)
    assert again.read_bytes() == path.read_bytes()


def test_extract_stops_on_count_or_snapshot_mismatch(batch, tmp_path):
    with pytest.raises(SourceError, match="snapshot counted 6"):
        write_window(
            FakeSource(synthetic_orders(5), count=6), "app", batch, tmp_path / "a"
        )
    with pytest.raises(SourceError, match="repeatable-read"):
        write_window(
            FakeSource([], isolation="read committed"), "app", batch, tmp_path / "b"
        )


def run_command(s3, rows, *extra):
    """Run the command line against the fake lake. Return each source connection."""
    opened = []

    @contextmanager
    def fake_open(source):
        opened.append(source)
        yield FakeSource(rows), (1, "on")

    argv = [
        *("--region", "eu-central-1", "--parameter", "/test/config"),
        *("--schema", "app", "--ca-file", "test-ca.crt", "--table", "orders"),
        *("--start", "2026-10-01T00:00:00Z", "--end", "2026-11-02T00:00:00Z"),
        *("--bucket", "test-lake", *extra),
    ]
    with (
        patch("cdebite.extract_postgres.open_source", fake_open),
        patch("cdebite.extract_postgres.boto3.Session") as session,
    ):
        session.return_value.client.return_value = s3
        main(argv)
    return opened


def test_command_commits_once_then_reuses_without_the_source(batch, capsys):
    s3, rows = FakeS3(), synthetic_orders(3)
    assert len(run_command(s3, rows)) == 1
    first = capsys.readouterr().out
    assert "status=committed" in first
    assert "rows=3 | source_rows=3 | files=1" in first

    assert run_command(s3, rows, "--run-id", "retry") == []
    assert "status=reused" in capsys.readouterr().out
    manifest = json.loads(s3.objects[batch.manifest_key])
    assert manifest["run_id"] == "manual"
    assert manifest["extracted_at"] > manifest["snapshot_started_at"]


def test_command_rejects_local_times_and_revision_zero():
    for extra in (("--start", "2026-10-01T01:00:00+01:00"), ("--revision", "0")):
        with pytest.raises(SystemExit) as stopped:
            run_command(FakeS3(), [], *extra)
        assert stopped.value.code == 2


def test_library_errors_never_print_row_values():
    s3 = FakeS3()
    rows = synthetic_orders(1)
    rows[0] = (*rows[0][:2], Decimal("1.239"), *rows[0][3:])
    with pytest.raises(SystemExit) as stopped:
        run_command(s3, rows)
    assert str(stopped.value) == "Extraction failed: ArrowInvalid"
    assert s3.objects == {}
