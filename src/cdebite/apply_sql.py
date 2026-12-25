"""Apply one versioned SQL file to the warehouse and list the resulting tables."""

import argparse
from pathlib import Path

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.postgres_source import safe_reason
from cdebite.redshift_data import (
    Warehouse,
    WarehouseError,
    fetch,
    run,
    split_statements,
)

# Column counts per user table, so a reviewer can see what the file created.
TABLE_SUMMARY = """
    select table_schema, table_name, count(*)
    from information_schema.columns
    where left(table_schema, 3) <> 'pg_' and table_schema <> 'information_schema'
    group by table_schema, table_name
    order by table_schema, table_name
"""


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("sql_file", type=Path, help="Versioned SQL file to apply")
    parser.add_argument("--workgroup", required=True)
    parser.add_argument("--database", required=True)
    parser.add_argument(
        "--secret-arn", required=True, help="Secrets Manager ARN of the login"
    )
    parser.add_argument("--profile", help="AWS profile. Omit on the runner.")
    parser.add_argument("--region", default="eu-central-1")
    args = parser.parse_args(argv)

    statements = split_statements(args.sql_file.read_text())
    warehouse = Warehouse(args.workgroup, args.database, args.secret_arn)
    try:
        aws = boto3.Session(profile_name=args.profile, region_name=args.region)
        client = aws.client("redshift-data")
        run(client, warehouse, statements, f"apply-{args.sql_file.stem}")
        summary = run(client, warehouse, [TABLE_SUMMARY], "list-tables")
        tables = fetch(client, summary)
    except WarehouseError as error:
        raise SystemExit(str(error)) from None
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"Data API request failed: {safe_reason(error)}") from None

    print(f"applied={args.sql_file.name} | statements={len(statements)}")
    for schema, table, columns in tables:
        print(f"{schema}.{table} | columns={columns}")


if __name__ == "__main__":
    main()
