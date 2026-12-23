"""Exercise S3 range reads with real Parquet bytes and simulated S3 responses."""

import io
import sys
from datetime import date
from unittest.mock import Mock, call, patch

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from botocore.exceptions import ClientError
from botocore.response import StreamingBody

from cdebite.profile_s3 import (
    FEEDS,
    describe,
    first_part,
    main,
    parse_month,
    profile_month,
    property_kind,
    read_footer,
)

DAY = date(2026, 10, 1)


def parquet_bytes(table: pa.Table) -> bytes:
    out = io.BytesIO()
    pq.write_table(table, out, compression="snappy", row_group_size=2)
    return out.getvalue()


def responses(data: bytes) -> tuple[dict, dict]:
    size = len(data)
    start = size - 8 - int.from_bytes(data[-8:-4], "little")
    return (
        {
            "Body": StreamingBody(io.BytesIO(data[-8:]), 8),
            "ETag": '"revision-1"',
            "ContentRange": f"bytes {size - 8}-{size - 1}/{size}",
        },
        {"Body": StreamingBody(io.BytesIO(data[start:-8]), size - start - 8)},
    )


def test_only_trailer_and_metadata_are_requested():
    data = parquet_bytes(pa.table({"event_id": [1, 2, 3]}))
    full = pq.read_metadata(pa.BufferReader(data))
    start = len(data) - full.serialized_size - 8
    s3 = Mock()
    s3.get_object.side_effect = responses(data)
    metadata = read_footer(s3, "source", "events.parquet")
    assert metadata.equals(full)
    assert s3.get_object.call_args_list == [
        call(Bucket="source", Key="events.parquet", Range="bytes=-8"),
        call(
            Bucket="source",
            Key="events.parquet",
            Range=f"bytes={start}-{len(data) - 9}",
            IfMatch='"revision-1"',
        ),
    ]


def test_summary_counts_nested_field_once_and_separates_partitions():
    table = pa.table(
        {
            "event_id": [1, 2, 3],
            "event_properties": [{"label": "private-value", "n": 1}, None, None],
            "year": [2026, 2026, 2026],
            "unexpected": [1, 1, 1],
        }
    )
    report = describe(
        "app_events", pq.read_metadata(pa.BufferReader(parquet_bytes(table)))
    )
    assert "rows=3 | fields=4 | row_groups=2 | codecs=SNAPPY" in report
    assert "missing=['session_id'" in report
    assert "path_only=['month', 'day']" in report
    assert "unlisted=['unexpected']" in report
    assert "'event_properties'=struct<" in report
    assert "private-value" not in report


@pytest.mark.parametrize(
    "trailer", [b"not-PARQ", b"PAR1", bytes(4) + b"PAR1", b"1234PAR1"]
)
def test_bad_trailer_stops_before_second_read(trailer):
    s3 = Mock()
    s3.get_object.return_value = {
        "Body": io.BytesIO(trailer),
        "ContentRange": "bytes 92-99/100",
    }
    with pytest.raises(ValueError):
        read_footer(s3, "source", "events.parquet")
    s3.get_object.assert_called_once()
    assert s3.get_object.return_value["Body"].closed


def test_truncated_metadata_is_rejected():
    trailer, footer = responses(parquet_bytes(pa.table({"ping_id": [1]})))
    footer["Body"] = io.BytesIO(b"short")
    s3 = Mock()
    s3.get_object.side_effect = [trailer, footer]
    with pytest.raises(ValueError, match="Incomplete"):
        read_footer(s3, "source", "pings.parquet")


@pytest.fixture
def session(monkeypatch):
    monkeypatch.setattr(
        "sys.argv",
        [
            "profile_s3",
            "--profile",
            "test-reader",
            "--region",
            "eu-central-1",
            "--bucket",
            "test-source",
            "--date",
            "2026-10-01",
        ],
    )
    with patch("cdebite.profile_s3.boto3.Session") as mock_session:
        yield mock_session


def test_command_targets_one_known_part_per_feed(session, capsys):
    events = parquet_bytes(pa.table({"event_id": ["sensitive-value"]}))
    gps = parquet_bytes(
        pa.table({"ping_id": [1, 2], "latitude": [41.123456, 41.23456]})
    )
    s3 = session.return_value.client.return_value
    s3.get_object.side_effect = [*responses(events), *responses(gps)]
    main()
    session.assert_called_once_with(
        profile_name="test-reader", region_name="eu-central-1"
    )
    session.return_value.client.assert_called_once_with("s3")
    keys = [invocation.kwargs["Key"] for invocation in s3.get_object.call_args_list]
    suffix = "year=2026/month=10/day=01/part-000.snappy.parquet"
    assert (
        keys
        == [f"cdebite/app_events/{suffix}"] * 2
        + [f"cdebite/driver_gps_pings/{suffix}"] * 2
    )
    assert first_part("app_events", DAY) == keys[0]
    report = capsys.readouterr().out
    assert "app_events | rows=1" in report
    assert "driver_gps_pings | rows=2" in report
    assert "sensitive-value" not in report and "41.123456" not in report


@pytest.mark.parametrize("code", ["AccessDenied", "PreconditionFailed"])
def test_aws_failure_is_redacted_and_stops_the_check(session, capsys, code):
    error = ClientError(
        {"Error": {"Code": code, "Message": "private-details"}}, "GetObject"
    )
    trailer, _ = responses(parquet_bytes(pa.table({"event_id": [1]})))
    s3 = session.return_value.client.return_value
    s3.get_object.side_effect = (
        [trailer, error] if code == "PreconditionFailed" else [error]
    )
    with pytest.raises(SystemExit) as exc:
        main()
    assert str(exc.value) == f"app_events failed: {code}"
    assert "private-details" not in capsys.readouterr().out


def feed_table(feed, ids, delays, properties=None):
    """Make files with the types confirmed by the October 1 footer reads."""
    fields = {name: pa.nulls(len(ids), pa.large_string()) for name in FEEDS[feed]}
    fields[FEEDS[feed][0]] = pa.array(ids, pa.large_string())
    if feed == "app_events":
        start, end = "event_timestamp", "ingested_at"
        fields["event_properties"] = pa.array(properties, pa.large_string())
    else:
        start, end = "ping_timestamp", "received_at"
        for name in ("latitude", "longitude", "speed_kmh", "heading_deg", "accuracy_m"):
            fields[name] = pa.array([41.123456] * len(ids), pa.float64())
        fields["battery_pct"] = pa.nulls(len(ids), pa.int64())
    fields[start] = pa.array([0] * len(ids), pa.timestamp("us", "UTC"))
    fields[end] = pa.array(delays, pa.timestamp("us", "UTC"))
    return pa.table(fields)


def listed_part(feed, day, table, part=0):
    key = first_part(feed, DAY.replace(day=day)).replace("part-000", f"part-{part:03d}")
    data = parquet_bytes(table)
    item = {"Key": key, "Size": len(data), "ETag": '"revision"'}
    return item, {"Body": StreamingBody(io.BytesIO(data), len(data))}


def test_month_counts_every_part_and_checks_ids_across_pages():
    feed = "app_events"
    first, a = listed_part(
        feed,
        1,
        feed_table(
            feed,
            ["private-id", "b", "c"],
            [1, -1, 86_400_000_000],
            ['{"private": 1}', "[]", None],
        ),
    )
    second, b = listed_part(
        feed,
        1,
        feed_table(
            feed, ["private-id", "  "], [86_400_000_001, None], ["  ", "broken"]
        ),
        part=1,
    )
    drift, c = listed_part(feed, 3, pa.table({"event_id": ["x", "y"]}))
    s3 = Mock()
    paginator = s3.get_paginator.return_value
    paginator.paginate.return_value = [
        {"Contents": [first, {"Key": "_SUCCESS"}]},
        {"Contents": [second, drift, {"Key": "day=32/bad.parquet"}]},
    ]
    s3.get_object.side_effect = [a, b, c]
    result = profile_month(s3, "source", feed, DAY)
    paginator.paginate.assert_called_once_with(
        Bucket="source", Prefix="cdebite/app_events/year=2026/month=10/"
    )
    assert s3.get_object.call_args_list == [
        call(Bucket="source", Key=item["Key"], IfMatch=item["ETag"])
        for item in (first, second, drift)
    ]
    assert "files=3 | days=2/31 | rows=7" in result
    assert "missing_days=[2, 4," in result
    assert "multi_part_days=[1] | bad_paths=1" in result
    assert "drift_files=1 | drift_days=[3] | skipped_rows=2" in result
    assert "missing_ids=1 | repeated_ids=1" in result
    assert (
        "missing_times=1 | negative_lags=1 | over_24h=1 | max_lag_seconds=86400.000001"
        in result
    )
    assert "objects=1 | other_json=1 | null=1 | blank=1 | invalid=1" in result
    assert "private" not in result


def test_month_cli_reads_both_feeds_without_displaying_row_values(
    session, monkeypatch, capsys
):
    monkeypatch.setattr("sys.argv", [*sys.argv[:-2], "--month", "2026-10"])
    s3 = session.return_value.client.return_value
    events, a = listed_part(
        "app_events", 1, feed_table("app_events", ["secret"], [5], ["{}"])
    )
    gps, b = listed_part(
        "driver_gps_pings", 1, feed_table("driver_gps_pings", ["secret"], [0])
    )
    s3.get_paginator.return_value.paginate.side_effect = [
        [{"Contents": [events]}],
        [{"Contents": [gps]}],
    ]
    s3.get_object.side_effect = [a, b]
    main()
    text = capsys.readouterr().out
    assert "Monthly profile for 2026-10" in text
    assert "driver_gps_pings | files=1 | days=1/31 | rows=1" in text
    assert text.count("drift_files=0") == text.count("repeated_ids=0") == 2
    assert "max_lag_seconds=0.0\n" in text
    assert text.count("event_properties") == 1
    assert "secret" not in text and "41.123456" not in text


def test_coverage_of_empty_february_and_no_reads_for_empty_list():
    s3 = Mock()
    s3.get_paginator.return_value.paginate.return_value = [{}]
    result = profile_month(s3, "source", "app_events", parse_month("2024-02"))
    s3.get_object.assert_not_called()
    assert "files=0 | days=0/29 | rows=0" in result
    assert "max_lag_seconds=n/a" in result


def test_month_checks_column_types_and_order_even_with_identical_names():
    feed = "driver_gps_pings"
    table = feed_table(feed, ["ping"], [0])
    wrong_type = table.set_column(0, "ping_id", pa.array(["ping"], pa.string()))
    reordered = table.select(table.column_names[::-1])
    items, responses = zip(
        listed_part(feed, 1, wrong_type),
        listed_part(feed, 2, reordered),
        listed_part(feed, 3, table.slice(0, 0)),
        strict=True,
    )
    s3 = Mock()
    s3.get_paginator.return_value.paginate.return_value = [{"Contents": items}]
    s3.get_object.side_effect = responses
    result = profile_month(s3, "source", feed, DAY)
    assert "empty_files=1" in result
    assert "drift_files=2 | drift_days=[1, 2] | skipped_rows=2" in result
    assert "max_lag_seconds=n/a" in result


def test_text_that_is_valid_json_can_still_be_a_non_object():
    assert property_kind('{"key": "value"}') == "objects"
    assert property_kind("null") == "other_json"
    assert property_kind('"{}"') == "other_json"
    assert property_kind(None) == "null"
    assert property_kind('{"key": NaN}') == "invalid"


def test_gps_repeats_separates_groups_and_extra_rows(session, monkeypatch, capsys):
    monkeypatch.setattr(
        "sys.argv", [*sys.argv[:-2], "--month", "2026-10", "--gps-repeats"]
    )
    feed = "driver_gps_pings"
    ids = ["private-exact", "private-receipt", "private-conflict"]
    first = feed_table(feed, [*ids, None, " "], [2, 2, 2, 2, 2])
    second = feed_table(feed, [*ids, ids[-1]], [2, 3, 3, 3])
    # Both revised readings match each other, but differ from the original.
    second = second.set_column(
        second.schema.get_field_index("latitude"),
        "latitude",
        pa.array([41.123456, 41.123456, 42.56789, 42.56789]),
    )
    item1, a = listed_part(feed, 1, first)
    item2, b = listed_part(feed, 2, second)
    s3 = session.return_value.client.return_value
    s3.get_paginator.return_value.paginate.return_value = [
        {"Contents": [item1]},
        {"Contents": [item2]},
    ]
    s3.get_object.side_effect = [a, b]
    main()
    report = capsys.readouterr().out
    s3.get_paginator.return_value.paginate.assert_called_once_with(
        Bucket="test-source", Prefix="cdebite/driver_gps_pings/year=2026/month=10/"
    )
    assert s3.get_object.call_count == 2
    assert "missing_ids=2 | repeated_ids=4" in report
    assert "distinct_ids=3 | ids_with_repeats=3" in report
    assert "identical_ids=1 | receipt_only_ids=1 | conflicting_ids=1" in report
    assert "exact_extra_rows=2 | cross_day_ids=3" in report
    assert "changed_fields_by_id | received_at=2 | latitude=1" in report
    assert all(
        s not in report for s in ("app_events", "private", "41.123456", "42.56789")
    )


def test_gps_repeats_handles_nulls_and_nan_within_one_day():
    feed = "driver_gps_pings"
    table = feed_table(feed, ["A", "A", "B", "B", "C"], [None] * 5)
    table = table.set_column(
        table.schema.get_field_index("speed_kmh"),
        "speed_kmh",
        pa.array([float("nan"), float("nan"), None, float("nan"), 0.0]),
    )
    item, response = listed_part(feed, 1, table)
    s3 = Mock()
    s3.get_paginator.return_value.paginate.return_value = [{"Contents": [item]}]
    s3.get_object.return_value = response
    report = profile_month(s3, "source", feed, DAY, gps_repeats=True)
    assert "distinct_ids=3 | ids_with_repeats=2" in report
    assert "identical_ids=1 | receipt_only_ids=0 | conflicting_ids=1" in report
    assert "exact_extra_rows=1 | cross_day_ids=0" in report
    assert "changed_fields_by_id | speed_kmh=1" in report


def test_gps_repeats_requires_month_before_contacting_aws(session, monkeypatch, capsys):
    monkeypatch.setattr("sys.argv", [*sys.argv, "--gps-repeats"])
    with pytest.raises(SystemExit) as exc:
        main()
    assert exc.value.code == 2
    assert "--gps-repeats requires --month" in capsys.readouterr().err
    session.assert_not_called()
