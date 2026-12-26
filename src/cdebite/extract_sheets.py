"""Snapshot one private Google Sheets tracker into the lake as a replayable batch.

Every cell is kept as the text the sheet displays, so formatting noise reaches
the raw layer unchanged. dbt applies the business types.
"""

import argparse
import hashlib
import json
import re
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

import boto3
import pyarrow as pa
import pyarrow.parquet as pq
import requests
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

# Lake and warehouse name, then the tracker's name as the owner supplied it.
TRACKERS = {
    "courier_shifts_incentives": "courier_shifts_incentives",
    "marketing_campaigns_promos": "marketing_campaigns_promos",
    "restaurant_commission_contracts": "restuarant_commission_contracts",
    "support_refunds_disputes": "support_refunds_disputes",
}
SHEETS_API = "https://sheets.googleapis.com/v4/spreadsheets"
READ_ONLY = ["https://www.googleapis.com/auth/spreadsheets.readonly"]


def column_names(headers: list[str]) -> list[str]:
    """Turn sheet headers into unique snake_case column names."""
    names = []
    for number, header in enumerate(headers, start=1):
        name = re.sub(r"[^a-z0-9]+", "_", str(header).strip().lower()).strip("_")
        name = name or f"column_{number}"
        if name[0].isdigit():
            name = f"c_{name}"
        while name in names:
            name = f"{name}_{number}"
        names.append(name)
    return names


def read_tracker(session, spreadsheet_id: str) -> tuple[str, list[list[str]]]:
    """Return the first tab's title and its displayed values, row by row."""
    meta = session.get(
        f"{SHEETS_API}/{spreadsheet_id}",
        params={"fields": "sheets.properties(title,index)"},
    )
    meta.raise_for_status()
    tabs = sorted(meta.json()["sheets"], key=lambda s: s["properties"]["index"])
    title = tabs[0]["properties"]["title"]
    values = session.get(
        f"{SHEETS_API}/{spreadsheet_id}/values/{quote(title, safe='')}",
        params={
            "majorDimension": "ROWS",
            "valueRenderOption": "FORMATTED_VALUE",
            "dateTimeRenderOption": "FORMATTED_STRING",
        },
    )
    values.raise_for_status()
    return title, values.json().get("values", [])


def tracker_table(rows: list[list[str]]) -> tuple[pa.Table, list[str]]:
    """Build an all-text table from the header row. Return it and the headers."""
    if not rows:
        raise SourceError("The tracker has no header row")
    headers, body = rows[0], rows[1:]
    names = column_names(headers)
    columns = {name: [] for name in names}
    for number, row in enumerate(body, start=2):
        if len(row) > len(names):
            raise SourceError(f"Sheet row {number} has cells beyond the headers")
        # The API omits trailing empty cells, so short rows end in nulls.
        padded = [*row, *[None] * (len(names) - len(row))]
        for name, value in zip(names, padded):
            columns[name].append(None if value is None else str(value))
    schema = pa.schema(
        [*(pa.field(name, pa.string()) for name in names), ("_row_number", pa.int32())]
    )
    data = {**columns, "_row_number": list(range(2, len(body) + 2))}
    return pa.table(data, schema=schema), [str(h) for h in headers]


def snapshot_tracker(
    session, spreadsheet_id: str, lake, bucket: str, batch: Batch, run_id: str
) -> tuple[dict, str]:
    """Reuse the window's snapshot, or read the tracker and publish one."""
    manifest = read_manifest(lake, bucket, batch)
    if manifest is not None:
        verify_files(lake, bucket, manifest)
        return manifest, "reused"

    title, rows = read_tracker(session, spreadsheet_id)
    table, headers = tracker_table(rows)
    # Sheet values reach local disk only inside this folder, which is removed on exit.
    with tempfile.TemporaryDirectory(prefix="cdebite-") as folder:
        path = Path(folder) / "part-00000.parquet"
        pq.write_table(table, path, compression="snappy")
        details = {
            "rows": table.num_rows,
            "source_name": TRACKERS[batch.table],
            "sheet_title": title,
            "source_headers": headers,
            "content_sha256": hashlib.sha256(
                json.dumps(rows, sort_keys=True).encode()
            ).hexdigest(),
            "columns": [
                {
                    "name": field.name,
                    "source_type": "integer" if field.name == "_row_number" else "text",
                    "parquet_type": str(field.type),
                }
                for field in table.schema
            ],
            "extracted_at": datetime.now(UTC).isoformat(),
            "run_id": run_id,
        }
        manifest, committed = publish_batch(lake, bucket, batch, [path], details)
    return manifest, "committed" if committed else "reused"


def api_status(response) -> str:
    """HTTP code and Google's status word, such as 403 PERMISSION_DENIED."""
    try:
        status = response.json()["error"]["status"]
    except (ValueError, KeyError, TypeError):
        status = "UNKNOWN"
    return f"{response.status_code} {status}"


def sheets_session(info: dict):
    """An HTTP session that signs requests as the read-only service account."""
    from google.auth.transport.requests import AuthorizedSession
    from google.oauth2.service_account import Credentials

    credentials = Credentials.from_service_account_info(info, scopes=READ_ONLY)
    return AuthorizedSession(credentials)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tracker", required=True, choices=TRACKERS)
    parser.add_argument("--start", required=True, type=utc_time)
    parser.add_argument("--end", required=True, type=utc_time)
    parser.add_argument("--revision", type=int, default=1)
    parser.add_argument(
        "--parameter", required=True, help="SSM parameter with the reader and IDs"
    )
    parser.add_argument("--bucket", required=True, help="Project lake bucket")
    parser.add_argument("--profile", help="AWS profile. Omit on the runner.")
    parser.add_argument("--region", default="eu-central-1")
    parser.add_argument("--run-id", default="manual")
    args = parser.parse_args(argv)
    try:
        batch = Batch("sheets", args.tracker, args.start, args.end, args.revision)
    except ValueError as error:
        parser.error(str(error))

    try:
        aws = boto3.Session(profile_name=args.profile, region_name=args.region)
        stored = aws.client("ssm").get_parameter(
            Name=args.parameter, WithDecryption=True
        )
        config = json.loads(stored["Parameter"]["Value"])
        spreadsheet_id = config["spreadsheets"][TRACKERS[args.tracker]]
        manifest, status = snapshot_tracker(
            sheets_session(config["service_account"]),
            spreadsheet_id,
            aws.client("s3"),
            args.bucket,
            batch,
            args.run_id,
        )
    except SourceError as error:
        raise SystemExit(str(error)) from None
    except BatchConflict as error:
        raise SystemExit(f"Batch conflict: {error}") from None
    except (BotoCoreError, ClientError) as error:
        raise SystemExit(f"AWS request failed: {safe_reason(error)}") from None
    except requests.HTTPError as error:
        # Google's status names the problem without echoing cells or IDs.
        raise SystemExit(f"Sheets API returned {api_status(error.response)}") from None
    # Other Google errors can echo cell values or IDs, so report only their type.
    except Exception as error:  # noqa: BLE001
        raise SystemExit(f"Sheets read failed: {type(error).__name__}") from None

    print(
        f"status={status} | batch_id={manifest['batch_id']} | rows={manifest['rows']} "
        f"| columns={len(manifest['source_headers'])}"
    )


if __name__ == "__main__":
    main()
