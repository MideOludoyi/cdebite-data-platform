"""Open a verified, read-only PostgreSQL source connection using an SSM parameter."""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlsplit

import boto3
import psycopg
from botocore.exceptions import BotoCoreError, ClientError


@dataclass(frozen=True)
class PostgresSource:
    """Runtime settings only. Credentials are fetched when a connection is opened."""

    profile: str | None
    region: str
    parameter: str
    schema: str
    ca_file: Path


class SourceError(RuntimeError):
    """A source connection failure safe to display to the operator."""


def safe_reason(error):
    """Return a short category without exposing connection details."""
    if isinstance(error, ClientError):
        return error.response.get("Error", {}).get("Code", "AWS request failed")
    detail = str(error).lower()
    categories = (
        ("does not match host", "Certificate hostname mismatch"),
        ("hostname mismatch", "Certificate hostname mismatch"),
        ("certificate has expired", "Certificate expired"),
        ("root certificate file", "Root certificate file unavailable"),
        ("certificate", "Certificate verification failed"),
        ("password authentication failed", "Authentication failed"),
        ("tenant or user not found", "Pooler user or project not found"),
        ("could not translate host", "Hostname resolution failed"),
        ("failed to resolve host", "Hostname resolution failed"),
        ("network is unreachable", "Network unreachable"),
        ("statement timeout", "Query exceeded the statement timeout"),
        ("timeout", "Connection timed out"),
        ("timed out", "Connection timed out"),
    )
    for text, label in categories:
        if text in detail:
            return label
    return getattr(error, "sqlstate", None) or type(error).__name__


def _connection_fields(value: str) -> dict:
    """Accept the supplied host or host/port/database form and explicit overrides."""
    cfg = {k.lower(): v for k, v in json.loads(value).items()}
    if not all(
        isinstance(cfg.get(k), str) and cfg[k] for k in ("host", "username", "password")
    ):
        raise SourceError("Credential format failed: missing required field")
    host = cfg["host"].strip()
    target = urlsplit(host if "://" in host else "//" + host)
    if not target.hostname or target.query or target.fragment:
        raise SourceError("Credential format failed: check host format")

    port = cfg.get("port") or cfg.get("db_port") or target.port or 5432
    database = (
        cfg.get("dbname")
        or cfg.get("database")
        or cfg.get("db")
        or cfg.get("db_name")
        or cfg.get("database_name")
        or target.path.strip("/")
        or "postgres"
    )
    return {
        "host": target.hostname,
        "port": int(port),
        "dbname": database,
        "user": cfg["username"],
        "password": cfg["password"],
    }


@contextmanager
def open_source(source: PostgresSource) -> Iterator[tuple[psycopg.Connection, tuple]]:
    """Yield the connection and its verified read-only result for this transaction."""
    ca = source.ca_file.expanduser().resolve()
    if not ca.is_file():
        raise SourceError(
            "Local check failed: Supabase CA missing from this environment"
        )

    stage = "AWS SSM"
    try:
        aws = boto3.Session(profile_name=source.profile, region_name=source.region)
        response = aws.client("ssm").get_parameter(
            Name=source.parameter, WithDecryption=True
        )
        stage = "Credential format"
        fields = _connection_fields(response["Parameter"]["Value"])
        stage = "PostgreSQL connection"
        connection = psycopg.connect(
            **fields,
            sslmode="verify-full",
            sslrootcert=str(ca),
            connect_timeout=10,
        )
    except (
        BotoCoreError,
        ClientError,
        psycopg.Error,
        OSError,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
    ) as error:
        raise SourceError(f"{stage} failed: {safe_reason(error)}") from None

    with connection as conn:
        try:
            conn.read_only = True
            row = conn.execute(
                "SELECT 1, current_setting('transaction_read_only')"
            ).fetchone()
        except psycopg.Error as error:
            raise SourceError(f"Read-only query failed: {safe_reason(error)}") from None
        if row != (1, "on"):
            raise SourceError("Read-only query failed: unexpected result")
        yield conn, row
