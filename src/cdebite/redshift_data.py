"""Run SQL on the private Redshift workgroup through the Redshift Data API."""

import re
import time
from dataclasses import dataclass

FINAL_STATES = {"FINISHED", "FAILED", "ABORTED"}


@dataclass(frozen=True)
class Warehouse:
    """Connection settings. The secret holds the password, so only its ARN is kept."""

    workgroup: str
    database: str
    secret_arn: str


class WarehouseError(RuntimeError):
    """A statement that failed, was aborted or did not finish in time."""


def split_statements(text: str) -> list[str]:
    """Split on semicolons that end a line. Full-line comments are dropped."""
    lines = [line for line in text.splitlines() if not line.lstrip().startswith("--")]
    parts = re.split(r";[ \t]*$", "\n".join(lines), flags=re.MULTILINE)
    return [part.strip() for part in parts if part.strip()]


def run(
    client,
    warehouse: Warehouse,
    sqls: list[str],
    name: str,
    poll_seconds: float = 1.0,
    timeout_seconds: float = 600,
) -> dict:
    """Run the statements as one transaction, wait, and return the final description.

    If any statement fails, Redshift rolls back the whole batch.
    """
    statement_id = client.batch_execute_statement(
        WorkgroupName=warehouse.workgroup,
        Database=warehouse.database,
        SecretArn=warehouse.secret_arn,
        Sqls=sqls,
        StatementName=name,
    )["Id"]
    deadline = time.monotonic() + timeout_seconds
    described = client.describe_statement(Id=statement_id)
    while described["Status"] not in FINAL_STATES:
        if time.monotonic() > deadline:
            client.cancel_statement(Id=statement_id)
            raise WarehouseError(f"{name} did not finish in {timeout_seconds:g}s")
        time.sleep(poll_seconds)
        described = client.describe_statement(Id=statement_id)
    if described["Status"] != "FINISHED":
        detail = described.get("Error") or "no error text"
        raise WarehouseError(f"{name} {described['Status'].lower()}: {detail}")
    return described


def fetch(client, described: dict, index: int = 0) -> list[list]:
    """Return the rows of one statement in a finished batch as Python values."""
    statement_id = described["SubStatements"][index]["Id"]
    rows, token = [], None
    while True:
        page = client.get_statement_result(
            Id=statement_id, **({"NextToken": token} if token else {})
        )
        for record in page["Records"]:
            rows.append(
                [
                    None if field.get("isNull") else next(iter(field.values()))
                    for field in record
                ]
            )
        if not (token := page.get("NextToken")):
            return rows
