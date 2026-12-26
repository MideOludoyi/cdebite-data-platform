"""Load a committed lake batch into Redshift landing and record it in the audit ledger."""

import argparse

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.extract_postgres import utc_time
from cdebite.extract_sheets import TRACKERS
from cdebite.lake_batch import Batch, BatchConflict
from cdebite.postgres_batch import WINDOW_TABLES
from cdebite.postgres_source import safe_reason
from cdebite.profile_s3 import FEEDS
from cdebite.redshift_data import Warehouse, WarehouseError
from cdebite.redshift_load import feed_batches, load_batch

SOURCES = {"supabase": WINDOW_TABLES, "s3": FEEDS, "sheets": TRACKERS}


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="supabase", choices=SOURCES)
    parser.add_argument(
        "--table", required=True, choices=sorted({*WINDOW_TABLES, *FEEDS, *TRACKERS})
    )
    parser.add_argument(
        "--start", required=True, type=utc_time, help="Inclusive UTC window start"
    )
    parser.add_argument(
        "--end", required=True, type=utc_time, help="Exclusive UTC window end"
    )
    parser.add_argument("--revision", type=int, default=1)
    parser.add_argument("--bucket", required=True, help="Project lake bucket")
    parser.add_argument("--workgroup", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument(
        "--secret-arn", required=True, help="Secrets Manager ARN of the login"
    )
    parser.add_argument("--profile", help="AWS profile. Omit on the runner.")
    parser.add_argument("--region", default="eu-central-1")
    args = parser.parse_args(argv)
    try:
        if args.table not in SOURCES[args.source]:
            raise ValueError(f"{args.source} has no table {args.table}")
        batch = Batch(args.source, args.table, args.start, args.end, args.revision)
    except ValueError as error:
        parser.error(str(error))

    try:
        aws = boto3.Session(profile_name=args.profile, region_name=args.region)
        s3, client = aws.client("s3"), aws.client("redshift-data")
        warehouse = Warehouse(args.workgroup, args.database, args.secret_arn)
        if args.source == "s3":
            # Feeds commit one batch per partition day. Load each day's latest revision.
            days = feed_batches(s3, args.bucket, args.table, args.start, args.end)
            results = [load_batch(s3, args.bucket, client, warehouse, b) for b in days]
        else:
            result = load_batch(s3, args.bucket, client, warehouse, batch)
    except BatchConflict as error:
        raise SystemExit(f"Batch conflict: {error}") from None
    except WarehouseError as error:
        raise SystemExit(str(error)) from None
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"AWS request failed: {safe_reason(error)}") from None

    if args.source == "s3":
        statuses = [r["status"] for r in results]
        print(
            f"feed={args.table} | days={len(results)} "
            f"| loaded={statuses.count('loaded')} | reused={statuses.count('reused')} "
            f"| manifest_rows={sum(r['manifest_rows'] for r in results)} "
            f"| landing_rows={sum(r['landing_rows'] for r in results)}"
        )
        return
    staged = result["staged_rows"]
    print(
        f"status={result['status']} | batch_id={batch.batch_id} "
        f"| manifest_rows={result['manifest_rows']} "
        f"| staged_rows={'-' if staged is None else staged} "
        f"| landing_rows={result['landing_rows']}"
    )


if __name__ == "__main__":
    main()
