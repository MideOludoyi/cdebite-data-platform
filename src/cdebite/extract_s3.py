"""Copy the partition days of a source S3 feed into the lake, one batch per day.

A day's batch is reused while its source files are unchanged. A late or
replaced file publishes the next revision of that day, which supersedes it.
"""

import argparse
import json
import re
import tempfile
from contextlib import closing
from dataclasses import replace
from datetime import UTC, datetime, time, timedelta
from pathlib import Path

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.extract_postgres import utc_time
from cdebite.lake_batch import (
    Batch,
    BatchConflict,
    publish_batch,
    read_manifest,
    verify_files,
)
from cdebite.postgres_source import SourceError, safe_reason
from cdebite.profile_s3 import FEEDS, FIELD_TYPES

PART = re.compile(r"year=(\d{4})/month=(\d{2})/day=(\d{2})/[^/]+\.parquet")


def feed_schema(feed: str) -> pa.Schema:
    """The documented field names and types, in file order."""
    return pa.schema(
        [(name, FIELD_TYPES.get(name, pa.large_string())) for name in FEEDS[feed]]
    )


def source_parts(
    s3, bucket: str, feed: str, start: datetime, end: datetime
) -> dict[datetime, list[dict]]:
    """List the feed's Parquet parts by partition day, for days in [start, end)."""
    if start.time() != time(0) or end.time() != time(0):
        raise SourceError("S3 feed windows must start and end at midnight UTC")
    prefix = f"cdebite/{feed}/"
    request = {"Bucket": bucket, "Prefix": prefix}
    days = {}
    while True:
        page = s3.list_objects_v2(**request)
        for item in page.get("Contents", []):
            name = item["Key"].removeprefix(prefix)
            if not name.endswith(".parquet"):
                continue
            match = PART.fullmatch(name)
            if match is None:
                raise SourceError(f"Unexpected feed path {item['Key']}")
            day = datetime(*map(int, match.groups()), tzinfo=UTC)
            if start <= day < end:
                part = {"key": item["Key"], "etag": item["ETag"], "bytes": item["Size"]}
                days.setdefault(day, []).append(part)
        if not page.get("IsTruncated"):
            break
        request["ContinuationToken"] = page["NextContinuationToken"]
    return {day: sorted(parts, key=lambda p: p["key"]) for day, parts in days.items()}


def download_parts(
    s3, bucket: str, feed: str, parts: list[dict], folder: Path
) -> tuple[list[Path], int]:
    """Save each part unchanged after checking its schema. Return paths and rows."""
    expected = feed_schema(feed)
    paths, rows = [], 0
    for number, part in enumerate(parts):
        response = s3.get_object(Bucket=bucket, Key=part["key"], IfMatch=part["etag"])
        path = folder / f"part-{number:05d}.parquet"
        with closing(response["Body"]) as body:
            path.write_bytes(body.read())
        metadata = pq.read_metadata(path)
        # COPY maps columns by position, so a drifted file must stop the run.
        if not metadata.schema.to_arrow_schema().equals(expected):
            raise SourceError(f"{part['key']} does not match the {feed} schema")
        paths.append(path)
        rows += metadata.num_rows
    return paths, rows


def copy_day(
    source, source_bucket: str, lake, bucket: str, batch: Batch, parts, run_id: str
) -> tuple[dict, str]:
    """Reuse the day's batch while its files are unchanged, else publish a revision."""
    while (manifest := read_manifest(lake, bucket, batch)) is not None:
        if manifest["source_objects"] == parts:
            verify_files(lake, bucket, manifest)
            return manifest, "reused"
        # A file arrived late or was replaced. The next revision supersedes this one.
        batch = replace(batch, revision=batch.revision + 1)

    # Source files reach local disk only inside this folder, which is removed on exit.
    with tempfile.TemporaryDirectory(prefix="cdebite-") as folder:
        paths, rows = download_parts(
            source, source_bucket, batch.table, parts, Path(folder)
        )
        columns = [
            {"name": f.name, "source_type": str(f.type), "parquet_type": str(f.type)}
            for f in feed_schema(batch.table)
        ]
        details = {
            "rows": rows,
            "source_bucket": source_bucket,
            "source_objects": parts,
            "columns": columns,
            "extracted_at": datetime.now(UTC).isoformat(),
            "run_id": run_id,
        }
        manifest, committed = publish_batch(lake, bucket, batch, paths, details)
    if not committed:
        return manifest, "reused"
    return manifest, "revised" if batch.revision > 1 else "committed"


def copy_window(
    source,
    source_bucket: str,
    lake,
    bucket: str,
    feed: str,
    start: datetime,
    end: datetime,
    run_id: str,
) -> list[tuple[dict, str]]:
    """Copy every partition day in the window that has files, one batch per day."""
    days = source_parts(source, source_bucket, feed, start, end)
    return [
        copy_day(
            source,
            source_bucket,
            lake,
            bucket,
            Batch("s3", feed, day, day + timedelta(days=1), 1),
            parts,
            run_id,
        )
        for day, parts in sorted(days.items())
    ]


def source_client(region: str, parameter: str | None, profile: str | None):
    """Use a named profile locally, or the read-only keys stored in Parameter Store."""
    if profile:
        return boto3.Session(profile_name=profile, region_name=region).client("s3")
    stored = boto3.client("ssm", region_name=region).get_parameter(
        Name=parameter, WithDecryption=True
    )
    keys = json.loads(stored["Parameter"]["Value"])
    return boto3.Session(
        aws_access_key_id=keys["access_key_id"],
        aws_secret_access_key=keys["secret_access_key"],
        region_name=region,
    ).client("s3")


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--feed", required=True, choices=FEEDS)
    parser.add_argument(
        "--start", required=True, type=utc_time, help="Inclusive UTC midnight"
    )
    parser.add_argument(
        "--end", required=True, type=utc_time, help="Exclusive UTC midnight"
    )
    parser.add_argument("--source-bucket", required=True, help="Institute bucket")
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--source-parameter", help="SSM parameter with read keys")
    source.add_argument("--source-profile", help="AWS profile for local runs")
    parser.add_argument("--bucket", required=True, help="Project lake bucket")
    parser.add_argument("--lake-profile", help="AWS profile for the lake")
    parser.add_argument("--region", default="eu-central-1")
    parser.add_argument("--run-id", default="manual")
    args = parser.parse_args(argv)
    if args.start >= args.end:
        parser.error("The window must end after it starts")

    try:
        client = source_client(args.region, args.source_parameter, args.source_profile)
        lake = boto3.Session(profile_name=args.lake_profile, region_name=args.region)
        results = copy_window(
            client,
            args.source_bucket,
            lake.client("s3"),
            args.bucket,
            args.feed,
            args.start,
            args.end,
            args.run_id,
        )
    except SourceError as error:
        raise SystemExit(str(error)) from None
    except BatchConflict as error:
        raise SystemExit(f"Batch conflict: {error}") from None
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"S3 request failed: {safe_reason(error)}") from None
    except (pa.ArrowException, OSError, ValueError, KeyError) as error:
        raise SystemExit(f"Copy failed: {safe_reason(error)}") from None

    statuses = [status for _, status in results]
    counts = " | ".join(
        f"{name}={statuses.count(name)}" for name in ("committed", "revised", "reused")
    )
    rows = sum(manifest["rows"] for manifest, _ in results)
    files = sum(len(manifest["source_objects"]) for manifest, _ in results)
    print(
        f"feed={args.feed} | days={len(results)} | {counts} "
        f"| rows={rows} | source_files={files}"
    )


if __name__ == "__main__":
    main()
