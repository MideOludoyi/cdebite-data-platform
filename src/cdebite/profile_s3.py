"""Inspect one daily Parquet footer or profile each feed for a calendar month."""

import argparse
import calendar
import json
import math
import re
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from datetime import date, timedelta

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError

# The date fields may come entirely from the S3 partition path.
PARTITION_FIELDS = ("year", "month", "day")
FEEDS = {
    "app_events": (
        "event_id",
        "session_id",
        "user_id",
        "order_id",
        "restaurant_id",
        "event_name",
        "event_timestamp",
        "ingested_at",
        "promo_code",
        "device_platform",
        "app_version",
        "city",
        "event_properties",
    ),
    "driver_gps_pings": (
        "ping_id",
        "courier_id",
        "order_id",
        "ping_timestamp",
        "received_at",
        "latitude",
        "longitude",
        "speed_kmh",
        "heading_deg",
        "accuracy_m",
        "courier_status",
        "battery_pct",
    ),
}

# Arrow names and types observed in both first parts on 1 October 2026.
TIMES = {
    "app_events": ("event_timestamp", "ingested_at"),
    "driver_gps_pings": ("ping_timestamp", "received_at"),
}
FIELD_TYPES = {
    **{name: pa.timestamp("us", tz="UTC") for pair in TIMES.values() for name in pair},
    "latitude": pa.float64(),
    "longitude": pa.float64(),
    "speed_kmh": pa.float64(),
    "heading_deg": pa.float64(),
    "accuracy_m": pa.float64(),
    "battery_pct": pa.int64(),
}
GPS_FIELDS = FEEDS["driver_gps_pings"][1:]  # All stored fields except the grouping ID.
_NAN = object()  # Treat two NaNs as equal while keeping them distinct from nulls.


def first_part(feed: str, day: date) -> str:
    return f"cdebite/{feed}/{day:year=%Y/month=%m/day=%d}/part-000.snappy.parquet"


def read_footer(s3, bucket: str, key: str) -> pq.FileMetaData:
    """Fetch the Parquet trailer and metadata, leaving the data pages in S3."""
    last = s3.get_object(Bucket=bucket, Key=key, Range="bytes=-8")
    with closing(last["Body"]) as body:
        trailer = body.read(8)
    if len(trailer) != 8 or trailer[4:] != b"PAR1":
        raise ValueError("Expected an unencrypted Parquet footer")

    # The last eight bytes give the little-endian metadata length and magic.
    size = int(last["ContentRange"].rsplit("/", 1)[1])
    length = int.from_bytes(trailer[:4], "little")
    start = size - 8 - length
    if length == 0 or start < 4:
        raise ValueError("Invalid Parquet metadata length")

    # If the object changes between requests, discard this attempt.
    footer = s3.get_object(
        Bucket=bucket, Key=key, Range=f"bytes={start}-{size - 9}", IfMatch=last["ETag"]
    )
    with closing(footer["Body"]) as body:
        metadata = body.read()
    if len(metadata) != length:
        raise ValueError("Incomplete Parquet metadata")
    return pq.read_metadata(pa.BufferReader(metadata + trailer))


def describe(feed: str, metadata: pq.FileMetaData) -> str:
    """Report top-level fields, never sample values or column statistics."""
    schema = metadata.schema.to_arrow_schema()
    codecs = set()
    for index in range(metadata.num_row_groups):
        group = metadata.row_group(index)
        codecs.update(group.column(i).compression for i in range(group.num_columns))

    missing = [name for name in FEEDS[feed] if name not in schema.names]
    path_only = [name for name in PARTITION_FIELDS if name not in schema.names]
    extra = [
        name for name in schema.names if name not in FEEDS[feed] + PARTITION_FIELDS
    ]
    fields = " | ".join(f"{field.name!r}={field.type!s}" for field in schema)
    return (
        f"{feed} | rows={metadata.num_rows} | fields={len(schema)} "
        f"| row_groups={metadata.num_row_groups} | codecs={','.join(sorted(codecs)) or 'none'}\n"
        f"  missing={missing!r} | unlisted={extra!r} | path_only={path_only!r}\n"
        f"  {fields}"
    )


def reject_constant(value: str) -> None:
    # Python's JSON decoder accepts NaN and Infinity unless explicitly rejected.
    raise ValueError("Non-JSON number")


def property_kind(text: str | None) -> str:
    """Distinguish missing text, JSON objects, other JSON values and bad text."""
    if text is None:
        return "null"
    if not text.strip():
        return "blank"
    try:
        parsed = json.loads(text, parse_constant=reject_constant)
    except (ValueError, RecursionError):
        return "invalid"
    return "objects" if isinstance(parsed, dict) else "other_json"


def read_part(s3, bucket: str, item: dict) -> pq.ParquetFile:
    """Read the exact object revision listed for this run, in memory only."""
    response = s3.get_object(Bucket=bucket, Key=item["Key"], IfMatch=item["ETag"])
    with closing(response["Body"]) as body:
        data = body.read()
    if len(data) != item["Size"]:
        raise ValueError("Incomplete Parquet object")
    return pq.ParquetFile(pa.BufferReader(data))


@dataclass(repr=False)
class GPSRepeats:
    """Compare values within each ping ID across all selected files in memory."""

    first: dict[str, tuple[int, tuple]] = field(default_factory=dict)
    variants: dict[str, set[tuple]] = field(default_factory=dict)
    cross_day: set[str] = field(default_factory=set)
    exact_extra_rows: int = 0

    def add(self, day: int, row: dict) -> None:
        identifier = row["ping_id"]
        values = tuple(
            _NAN if isinstance(value, float) and math.isnan(value) else value
            for value in (row[name] for name in GPS_FIELDS)
        )
        if identifier not in self.first:
            self.first[identifier] = (day, values)
            return
        first_day, original = self.first[identifier]
        if day != first_day:
            self.cross_day.add(identifier)
        # A, B, B contains one exact copy even though both Bs differ from A.
        versions = self.variants.setdefault(identifier, {original})
        if values in versions:
            self.exact_extra_rows += 1
        versions.add(values)

    def summary(self) -> list[str]:
        groups = Counter()
        changed_fields = Counter()
        for versions in self.variants.values():
            changed = {
                name
                for i, name in enumerate(GPS_FIELDS)
                if len({version[i] for version in versions}) > 1
            }
            changed_fields.update(changed)
            if not changed:
                groups["identical"] += 1
            elif changed == {"received_at"}:
                groups["receipt_only"] += 1
            else:
                groups["conflicting"] += 1
        changes = " | ".join(
            f"{name}={changed_fields[name]}"
            for name in GPS_FIELDS
            if changed_fields[name]
        )
        return [
            f"  distinct_ids={len(self.first)} | ids_with_repeats={len(self.variants)}",
            (
                f"  identical_ids={groups['identical']} | receipt_only_ids={groups['receipt_only']} "
                f"| conflicting_ids={groups['conflicting']}"
            ),
            f"  exact_extra_rows={self.exact_extra_rows} | cross_day_ids={len(self.cross_day)}",
            f"  changed_fields_by_id | {changes or 'none'}",
        ]


@dataclass
class RowChecks:
    """Accumulate checks across all parts of one feed, including repeated IDs."""

    seen: set[str] = field(default_factory=set, repr=False)
    counts: Counter = field(default_factory=Counter)
    max_lag: timedelta | None = None

    def add_part(
        self, feed: str, part: pq.ParquetFile, day: int, gps: GPSRepeats | None
    ) -> None:
        key = FEEDS[feed][0]
        occurred, arrived = TIMES[feed]
        columns = [key, occurred, arrived]
        if feed == "app_events":
            columns.append("event_properties")
        elif gps is not None:
            columns = list(FEEDS[feed])

        for batch in part.iter_batches(columns=columns, batch_size=4096):
            for row in batch.to_pylist():
                identifier = row[key]
                if identifier is None or not identifier.strip():
                    self.counts["missing_ids"] += 1
                else:
                    if identifier in self.seen:
                        self.counts["repeated_ids"] += 1
                    self.seen.add(identifier)
                    if gps is not None:
                        gps.add(day, row)

                if feed == "app_events":
                    self.counts[property_kind(row["event_properties"])] += 1
                if row[occurred] is None or row[arrived] is None:
                    self.counts["missing_times"] += 1
                    continue
                lag = row[arrived] - row[occurred]
                if lag < timedelta(0):
                    self.counts["negative_lags"] += 1
                    continue
                if self.max_lag is None or lag > self.max_lag:
                    self.max_lag = lag
                self.counts["over_24h"] += lag > timedelta(days=1)


def profile_month(
    s3, bucket: str, feed: str, month: date, *, gps_repeats: bool = False
) -> str:
    """Check all parts, including multiple files on the same day and paged lists."""
    if gps_repeats and feed != "driver_gps_pings":
        raise ValueError("Repeat analysis requires the GPS feed")
    gps = GPSRepeats() if gps_repeats else None
    prefix = f"cdebite/{feed}/{month:year=%Y/month=%m}/"
    last_day = calendar.monthrange(month.year, month.month)[1]
    expected = [
        (name, FIELD_TYPES.get(name, pa.large_string())) for name in FEEDS[feed]
    ]
    days = Counter()
    counts = Counter()
    drift_days = set()
    checks = RowChecks()
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix)
    for page in pages:
        for item in page.get("Contents", []):
            name = item["Key"].removeprefix(prefix)
            if not name.endswith(".parquet"):
                continue
            match = re.fullmatch(r"day=([0-9]{2})/[^/]+\.parquet", name)
            if not match or not 1 <= int(match[1]) <= last_day:
                counts["bad_paths"] += 1
                continue
            day = int(match[1])
            days[day] += 1
            with read_part(s3, bucket, item) as part:
                rows = part.metadata.num_rows
                counts["rows"] += rows
                counts["empty_files"] += rows == 0
                if [(f.name, f.type) for f in part.schema_arrow] != expected:
                    drift_days.add(day)
                    counts["drift_files"] += 1
                    counts["skipped_rows"] += rows
                    continue

                checks.add_part(feed, part, day, gps)

    missing = sorted(set(range(1, last_day + 1)) - days.keys())
    multiple = sorted(day for day, parts in days.items() if parts > 1)
    seconds = checks.max_lag.total_seconds() if checks.max_lag is not None else "n/a"
    counts.update(checks.counts)
    lines = [
        f"{feed} | files={days.total()} | days={len(days)}/{last_day} | rows={counts['rows']}",
        (
            f"  missing_days={missing} | multi_part_days={multiple} "
            f"| bad_paths={counts['bad_paths']} | empty_files={counts['empty_files']}"
        ),
        (
            f"  drift_files={counts['drift_files']} | drift_days={sorted(drift_days)} "
            f"| skipped_rows={counts['skipped_rows']}"
        ),
        f"  missing_ids={counts['missing_ids']} | repeated_ids={counts['repeated_ids']}",
        (
            f"  missing_times={counts['missing_times']} | negative_lags={counts['negative_lags']} "
            f"| over_24h={counts['over_24h']} | max_lag_seconds={seconds}"
        ),
    ]
    if feed == "app_events":
        lines.append(
            "  event_properties | "
            + " | ".join(
                f"{kind}={counts[kind]}"
                for kind in ("objects", "other_json", "null", "blank", "invalid")
            )
        )
    if gps is not None:
        lines.extend(gps.summary())
    return "\n".join(lines)


def parse_month(value: str) -> date:
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}", value):
        raise ValueError("Expected YYYY-MM")
    return date.fromisoformat(f"{value}-01")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", required=True, help="AWS source profile")
    parser.add_argument("--region", required=True, help="Source bucket region")
    parser.add_argument("--bucket", required=True, help="Source bucket name")
    period = parser.add_mutually_exclusive_group(required=True)
    period.add_argument(
        "--date", type=date.fromisoformat, help="YYYY-MM-DD, first part only"
    )
    period.add_argument(
        "--month", type=parse_month, help="YYYY-MM, read all daily parts"
    )
    parser.add_argument(
        "--gps-repeats",
        action="store_true",
        help="With --month, compare repeated GPS rows and skip app events.",
    )
    args = parser.parse_args()
    if args.gps_repeats and not args.month:
        parser.error("--gps-repeats requires --month")
    stage = "AWS session"
    try:
        session = boto3.Session(profile_name=args.profile, region_name=args.region)
        s3 = session.client("s3")
        if args.gps_repeats:
            stage = "driver_gps_pings"
            print(f"GPS repeat check for {args.month:%Y-%m}")
            print(profile_month(s3, args.bucket, stage, args.month, gps_repeats=True))
            return
        if args.month:
            print(f"Monthly profile for {args.month:%Y-%m}")
        else:
            print(f"Parquet summary for {args.date} (part-000 only)")
        for feed in FEEDS:
            stage = feed
            if args.month:
                print(profile_month(s3, args.bucket, feed, args.month))
            else:
                metadata = read_footer(s3, args.bucket, first_part(feed, args.date))
                print(describe(feed, metadata))
    except ClientError as exc:
        code = exc.response.get("Error", {}).get("Code", "AWS request failed")
        raise SystemExit(f"{stage} failed: {code}") from None
    except (
        BotoCoreError,
        pa.ArrowException,
        OSError,
        ValueError,
        KeyError,
        IndexError,
    ) as exc:
        raise SystemExit(f"{stage} failed: {type(exc).__name__}") from None


if __name__ == "__main__":
    main()
