"""Extract one PostgreSQL update window to the project lake as a replayable batch."""

import argparse
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

import boto3
import psycopg
import pyarrow as pa
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.lake_batch import (
    Batch,
    BatchConflict,
    publish_batch,
    read_manifest,
    verify_files,
)
from cdebite.postgres_batch import WINDOW_TABLES, write_window
from cdebite.postgres_source import (
    PostgresSource,
    SourceError,
    open_source,
    safe_reason,
)


def utc_time(value: str) -> datetime:
    """Accept only an explicit UTC time, such as 2026-10-01T00:00:00Z."""
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError:
        parsed = None
    if parsed is None or parsed.utcoffset() != timedelta(0):
        raise argparse.ArgumentTypeError(
            "use an explicit UTC time such as 2026-10-01T00:00:00Z"
        )
    return parsed.astimezone(UTC)


def extract_batch(
    source: PostgresSource, s3, bucket: str, batch: Batch, run_id: str
) -> tuple[dict, str]:
    """Reuse the committed batch, or extract and publish it. Return manifest and status."""
    manifest = read_manifest(s3, bucket, batch)
    if manifest is not None:
        verify_files(s3, bucket, manifest)
        return manifest, "reused"

    # Source rows reach local disk only inside this folder, which is removed on exit.
    with tempfile.TemporaryDirectory(prefix="cdebite-") as folder:
        path = Path(folder) / "part-00000.parquet"
        with open_source(source) as (conn, _):
            details = write_window(conn, source.schema, batch, path)
        details |= {"extracted_at": datetime.now(UTC).isoformat(), "run_id": run_id}
        manifest, committed = publish_batch(s3, bucket, batch, [path], details)
    return manifest, "committed" if committed else "reused"


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--profile", help="AWS profile for the source parameter. Omit on the runner."
    )
    parser.add_argument(
        "--region", required=True, help="AWS region of the source parameter"
    )
    parser.add_argument(
        "--parameter",
        required=True,
        help="SSM parameter name containing the source login",
    )
    parser.add_argument(
        "--schema", required=True, help="Application schema in the source database"
    )
    parser.add_argument(
        "--ca-file",
        required=True,
        type=Path,
        help="Path to the trusted PostgreSQL root CA",
    )
    parser.add_argument("--table", required=True, choices=WINDOW_TABLES)
    parser.add_argument(
        "--start", required=True, type=utc_time, help="Inclusive UTC window start"
    )
    parser.add_argument(
        "--end", required=True, type=utc_time, help="Exclusive UTC window end"
    )
    parser.add_argument(
        "--revision",
        type=int,
        default=1,
        help="Increase only after a reported batch conflict",
    )
    parser.add_argument("--bucket", required=True, help="Project lake bucket")
    parser.add_argument(
        "--lake-profile", help="AWS profile for the lake. Omit on the runner."
    )
    parser.add_argument("--lake-region", default="eu-central-1")
    parser.add_argument(
        "--run-id", default="manual", help="Orchestrator run ID for the manifest"
    )
    args = parser.parse_args(argv)
    try:
        batch = Batch("supabase", args.table, args.start, args.end, args.revision)
    except ValueError as error:
        parser.error(str(error))
    source = PostgresSource(
        profile=args.profile,
        region=args.region,
        parameter=args.parameter,
        schema=args.schema,
        ca_file=args.ca_file,
    )

    try:
        lake = boto3.Session(
            profile_name=args.lake_profile, region_name=args.lake_region
        )
        manifest, status = extract_batch(
            source, lake.client("s3"), args.bucket, batch, args.run_id
        )
    except SourceError as error:
        raise SystemExit(str(error)) from None
    except BatchConflict as error:
        raise SystemExit(f"Batch conflict: {error}") from None
    # Library messages can quote row values, so print only the error category.
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"Lake request failed: {safe_reason(error)}") from None
    except (psycopg.Error, pa.ArrowException, OSError, ValueError, TypeError) as error:
        raise SystemExit(f"Extraction failed: {safe_reason(error)}") from None

    total_bytes = sum(entry["bytes"] for entry in manifest["files"])
    print(
        f"status={status} | batch_id={manifest['batch_id']} | rows={manifest['rows']} "
        f"| source_rows={manifest['source_rows']} | files={len(manifest['files'])} "
        f"| bytes={total_bytes}"
    )
    print(f"manifest={batch.manifest_key}")


if __name__ == "__main__":
    main()
