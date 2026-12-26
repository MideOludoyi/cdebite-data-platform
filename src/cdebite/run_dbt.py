"""Run dbt with the warehouse login read from Secrets Manager at run time."""

import json
import os
import sys

import boto3
from botocore.exceptions import BotoCoreError, ClientError

from cdebite.postgres_source import safe_reason

DBT = os.environ.get("CDEBITE_DBT", "/opt/dbt-venv/bin/dbt")


def dbt_environment(secrets, secret_arn: str, base: dict) -> dict:
    """Return base plus the dbt login. The login stays out of files and arguments."""
    login = json.loads(secrets.get_secret_value(SecretId=secret_arn)["SecretString"])
    return base | {
        "DBT_REDSHIFT_USER": login["username"],
        "DBT_REDSHIFT_PASSWORD": login["password"],
    }


def main(argv=None):
    args = sys.argv[1:] if argv is None else argv
    try:
        env = dbt_environment(
            boto3.client("secretsmanager"),
            os.environ["CDEBITE_WAREHOUSE_SECRET_ARN"],
            dict(os.environ),
        )
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"Warehouse login unavailable: {safe_reason(error)}") from None
    # Replace this process so dbt's output and exit code reach Airflow directly.
    os.execve(DBT, [DBT, *args], env)


if __name__ == "__main__":
    main()
