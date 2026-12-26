"""Check copying S3 feed windows into the lake without AWS access."""

import io
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fakes import FakeS3

from cdebite.extract_s3 import copy_window, feed_schema
from cdebite.load_redshift import main as load_main
from cdebite.postgres_source import SourceError
from cdebite.redshift_load import feed_batches, landing_tables

OCT_1 = datetime(2026, 10, 1, tzinfo=UTC)
OCT_3 = datetime(2026, 10, 3, tzinfo=UTC)
FEED = "driver_gps_pings"


def gps_part(rows: int, schema: pa.Schema | None = None) -> bytes:
    schema = schema or feed_schema(FEED)
    values = {field.name: pa.array([None] * rows, type=field.type) for field in schema}
    buffer = io.BytesIO()
    pq.write_table(pa.table(values, schema=schema), buffer)
    return buffer.getvalue()


class FakeSource:
    """A paginated source bucket that serves each object only at its listed ETag."""

    def __init__(self, objects, page_size=2):
        self.objects = objects
        self.page_size = page_size

    def list_objects_v2(self, *, Bucket, Prefix, ContinuationToken="0"):
        keys = sorted(key for key in self.objects if key.startswith(Prefix))
        start = int(ContinuationToken)
        page = keys[start : start + self.page_size]
        more = start + self.page_size < len(keys)
        response = {
            "Contents": [
                {"Key": key, "ETag": f'"{key}"', "Size": len(self.objects[key])}
                for key in page
            ],
            "IsTruncated": more,
        }
        if more:
            response["NextContinuationToken"] = str(start + self.page_size)
        return response

    def get_object(self, *, Bucket, Key, IfMatch):
        assert IfMatch == f'"{Key}"'
        return {"Body": io.BytesIO(self.objects[Key])}


def day_key(day: int, part: int = 0) -> str:
    return (
        f"cdebite/driver_gps_pings/year=2026/month=10/day={day:02d}/"
        f"part-{part:03d}.snappy.parquet"
    )


@pytest.fixture
def source():
    return FakeSource(
        {
            day_key(1): gps_part(3),
            day_key(2): gps_part(2),
            day_key(2, 1): gps_part(1),
            day_key(3): gps_part(5),
            "cdebite/driver_gps_pings/_SUCCESS": b"",
        }
    )


def copy(source, lake, start=OCT_1, end=OCT_3, run_id="run-1"):
    return copy_window(source, "src", lake, "lake", FEED, start, end, run_id)


def test_each_partition_day_becomes_one_batch_of_original_parts(source):
    lake = FakeS3()

    results = copy(source, lake)

    assert [(m["batch_id"], m["rows"], status) for m, status in results] == [
        ("20261001T000000Z_20261002T000000Z_r1", 3, "committed"),
        ("20261002T000000Z_20261003T000000Z_r1", 3, "committed"),
    ]
    day_two, _ = results[1]
    assert [part["key"] for part in day_two["source_objects"]] == [
        day_key(2),
        day_key(2, 1),
    ]
    assert [lake.objects[entry["key"]] for entry in day_two["files"]] == [
        source.objects[day_key(2)],
        source.objects[day_key(2, 1)],
    ]
    assert day_two["columns"][0] == {
        "name": "ping_id",
        "source_type": "large_string",
        "parquet_type": "large_string",
    }


def test_replay_reuses_every_unchanged_day(source):
    lake = FakeS3()
    copy(source, lake)
    writes = list(lake.writes)

    results = copy(source, lake, run_id="run-2")

    assert [status for _, status in results] == ["reused", "reused"]
    assert lake.writes == writes


def test_a_late_file_publishes_the_next_revision_of_its_day(source):
    lake = FakeS3()
    copy(source, lake)
    source.objects[day_key(2, 2)] = gps_part(4)

    results = copy(source, lake, run_id="run-2")

    assert [(m["batch_id"][-2:], m["rows"], status) for m, status in results] == [
        ("r1", 3, "reused"),
        ("r2", 7, "revised"),
    ]
    batches = feed_batches(lake, "lake", FEED, OCT_1, OCT_3)
    assert [batch.batch_id for batch in batches] == [
        "20261001T000000Z_20261002T000000Z_r1",
        "20261002T000000Z_20261003T000000Z_r2",
    ]


def test_a_window_without_files_commits_nothing(source):
    lake = FakeS3()
    november = datetime(2026, 11, 1, tzinfo=UTC)

    assert copy(source, lake, november, november + timedelta(days=1)) == []
    assert lake.writes == []


def test_a_drifted_part_stops_the_copy():
    drifted = feed_schema(FEED).remove(0)
    source = FakeSource({day_key(1): gps_part(1, drifted)})

    with pytest.raises(SourceError, match="does not match"):
        copy(source, FakeS3())


@pytest.mark.parametrize(
    ("objects", "start", "message"),
    [
        ({"cdebite/driver_gps_pings/2026-10-01.parquet": b""}, OCT_1, "Unexpected"),
        ({}, datetime(2026, 10, 1, 6, tzinfo=UTC), "midnight"),
    ],
)
def test_unclear_paths_and_windows_are_refused(objects, start, message):
    with pytest.raises(SourceError, match=message):
        copy(FakeSource(objects), FakeS3(), start=start)


def test_feed_text_lands_in_wide_varchar_columns():
    columns = [
        {"name": f.name, "source_type": str(f.type), "parquet_type": str(f.type)}
        for f in feed_schema("app_events")
    ]

    template, _ = landing_tables("app_events", columns)

    assert '"event_properties" varchar(65535)' in template
    assert '"event_timestamp" timestamp' in template


def test_the_loader_refuses_a_table_from_another_source():
    with pytest.raises(SystemExit):
        load_main(
            [
                "--source",
                "s3",
                "--table",
                "orders",
                "--start",
                "2026-10-01T00:00:00Z",
                "--end",
                "2026-10-02T00:00:00Z",
                "--bucket",
                "lake",
                "--workgroup",
                "wg",
                "--database",
                "db",
                "--secret-arn",
                "arn:test:secret",
            ]
        )
