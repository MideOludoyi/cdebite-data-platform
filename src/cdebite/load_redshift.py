"""Load a committed lake batch into Redshift landing and record it in the audit ledger."""

import argparse

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.extract_postgres import utc_time
from cdebite.lake_batch import Batch, BatchConflict
from cdebite.postgres_batch import WINDOW_TABLES
from cdebite.postgres_source import safe_reason
from cdebite.redshift_data import Warehouse, WarehouseError
from cdebite.redshift_load import load_batch


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", required=True, choices=WINDOW_TABLES)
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
        batch = Batch("supabase", args.table, args.start, args.end, args.revision)
    except ValueError as error:
        parser.error(str(error))

    try:
        aws = boto3.Session(profile_name=args.profile, region_name=args.region)
        result = load_batch(
            aws.client("s3"),
            args.bucket,
            aws.client("redshift-data"),
            Warehouse(args.workgroup, args.database, args.secret_arn),
            batch,
        )
    except BatchConflict as error:
        raise SystemExit(f"Batch conflict: {error}") from None
    except WarehouseError as error:
        raise SystemExit(str(error)) from None
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"AWS request failed: {safe_reason(error)}") from None

    staged = result["staged_rows"]
    print(
        f"status={result['status']} | batch_id={batch.batch_id} "
        f"| manifest_rows={result['manifest_rows']} "
        f"| staged_rows={'-' if staged is None else staged} "
        f"| landing_rows={result['landing_rows']}"
    )


if __name__ == "__main__":
    main()
