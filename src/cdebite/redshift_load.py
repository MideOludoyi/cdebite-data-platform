"""Load a committed lake batch into Redshift landing with a reconciled audit record."""

import json
import re
from contextlib import closing
from datetime import UTC, datetime

from cdebite.lake_batch import (
    Batch,
    BatchConflict,
    put_identical,
    read_manifest,
    sha256_base64,
    verify_files,
)
from cdebite.redshift_data import Warehouse, WarehouseError, fetch, run

# Text lengths follow the source type. COPY fails loudly on a longer value.
TEXT_LENGTHS = {"uuid": 36, "USER-DEFINED": 256, "json": 65535, "jsonb": 65535}
REDSHIFT_TYPES = {
    "int16": "smallint",
    "int32": "integer",
    "int64": "bigint",
    "bool": "boolean",
    "float": "real",
    "double": "double precision",
    "date32[day]": "date",
    # Parquet UTC instants load into timestamp columns that hold UTC.
    "timestamp[us, tz=UTC]": "timestamp",
    "timestamp[us]": "timestamp",
}
IDENTIFIER = re.compile(r"[a-z_][a-z0-9_]*")


def redshift_type(column: dict) -> str:
    parquet = column["parquet_type"]
    if parquet in ("string", "large_string"):
        # Feed files mark free text as large_string, which may hold JSON documents.
        default = 65535 if parquet == "large_string" else 4096
        return f"varchar({TEXT_LENGTHS.get(column['source_type'], default)})"
    if decimal := re.fullmatch(r"decimal128\((\d+), (\d+)\)", parquet):
        return f"decimal({decimal[1]}, {decimal[2]})"
    if parquet in REDSHIFT_TYPES:
        return REDSHIFT_TYPES[parquet]
    raise ValueError(f"No Redshift type for {column['name']} ({parquet})")


def landing_tables(table: str, columns: list[dict]) -> list[str]:
    """Create the COPY template and landing table from the manifest's recorded schema."""
    names = [table, *(column["name"] for column in columns)]
    if not all(IDENTIFIER.fullmatch(name) for name in names):
        raise ValueError(f"Unsafe table or column name in {table}")
    fields = ", ".join(f'"{c["name"]}" {redshift_type(c)}' for c in columns)
    return [
        f"create table if not exists copy_stage.{table} ({fields})",
        (
            f"create table if not exists landing.{table} ({fields}, "
            "_batch_id varchar(64) not null, _loaded_at timestamp not null)"
        ),
    ]


def literal(value) -> str:
    """Quote a value for SQL. BatchExecuteStatement accepts no bind parameters."""
    text = str(value)
    if "'" in text or "\\" in text:
        raise ValueError("Refusing a SQL literal that contains a quote or backslash")
    return f"'{text}'"


def utc_text(moment) -> str:
    # Warehouse timestamps hold UTC instants without an offset.
    return moment.strftime("%Y-%m-%d %H:%M:%S")


def load_key(raw_key: str) -> str:
    """Redshift may read load/ only, so accepted files are copied out of raw/."""
    if not raw_key.startswith("raw/"):
        raise ValueError(f"Expected a raw/ key, got {raw_key}")
    return "load/" + raw_key.removeprefix("raw/")


def copy_manifest_key(batch: Batch) -> str:
    return (
        f"manifests/redshift/{batch.source}/{batch.table}/"
        f"batch_id={batch.batch_id}.manifest"
    )


def stage_table(batch: Batch) -> str:
    name = f"{batch.table}__{batch.batch_id.lower()}"
    if not re.fullmatch(r"[a-z0-9_]+", name):
        raise ValueError(f"Unsafe staging table name: {name}")
    return f"copy_stage.{name}"


def prepare_load(s3, bucket: str, batch: Batch, manifest: dict) -> str:
    """Copy each accepted file into load/ and write the COPY manifest. Return its key."""
    entries = []
    for entry in manifest["files"]:
        response = s3.get_object(Bucket=bucket, Key=entry["key"])
        with closing(response["Body"]) as body:
            data = body.read()
        if sha256_base64(data) != entry["sha256"]:
            raise BatchConflict(f"{entry['key']} does not match its manifest")
        key = load_key(entry["key"])
        put_identical(s3, bucket, key, data)
        # COPY needs the exact size of each Parquet file.
        entries.append(
            {
                "url": f"s3://{bucket}/{key}",
                "mandatory": True,
                "meta": {"content_length": len(data)},
            }
        )
    body = json.dumps({"entries": entries}, indent=2, sort_keys=True).encode()
    put_identical(s3, bucket, copy_manifest_key(batch), body)
    return copy_manifest_key(batch)


def _same_batch(batch: Batch) -> str:
    return (
        f"source = {literal(batch.source)} and source_table = {literal(batch.table)} "
        f"and batch_id = {literal(batch.batch_id)}"
    )


def ledger_statements(batch: Batch) -> list[str]:
    return [
        (
            "select manifest_sha256, loaded_rows from audit.batch_loads "
            f"where {_same_batch(batch)}"
        ),
        (
            f"select count(*) from landing.{batch.table} "
            f"where _batch_id = {literal(batch.batch_id)}"
        ),
    ]


def stage_statements(batch: Batch, bucket: str, copy_manifest: str) -> list[str]:
    stage = stage_table(batch)
    return [
        f"drop table if exists {stage}",
        f"create table {stage} (like copy_stage.{batch.table})",
        (
            f"copy {stage} from {literal(f's3://{bucket}/{copy_manifest}')} "
            "iam_role default format as parquet manifest"
        ),
        f"select count(*) from {stage}",
    ]


def merge_statements(batch: Batch, manifest_rows: int, manifest_sha: str) -> list[str]:
    """Replace this batch's rows and ledger entry in one transaction.

    The lock makes competing loads wait their turn. Deleting first means a repeated
    merge leaves one copy of the batch, never two.
    """
    stage, landing = stage_table(batch), f"landing.{batch.table}"
    batch_id = literal(batch.batch_id)
    ledger_values = [
        literal(batch.source),
        literal(batch.table),
        batch_id,
        literal(utc_text(batch.start)),
        literal(utc_text(batch.end)),
        str(int(batch.revision)),
        literal(batch.manifest_key),
        literal(manifest_sha),
        str(int(manifest_rows)),
        "count(*)",
        "'loaded'",
        "sysdate",
    ]
    return [
        f"lock audit.batch_loads, {landing}",
        f"delete from {landing} where _batch_id = {batch_id}",
        f"insert into {landing} select *, {batch_id}, sysdate from {stage}",
        f"delete from audit.batch_loads where {_same_batch(batch)}",
        (
            "insert into audit.batch_loads (source, source_table, batch_id, "
            "window_start, window_end, revision, manifest_key, manifest_sha256, "
            "manifest_rows, loaded_rows, status, loaded_at) "
            f"select {', '.join(ledger_values)} from {landing} "
            f"where _batch_id = {batch_id}"
        ),
        f"drop table {stage}",
    ]


def read_ledger(client, warehouse: Warehouse, batch: Batch, name: str):
    described = run(client, warehouse, ledger_statements(batch), name)
    ledger = fetch(client, described, 0)
    ((landing_rows,),) = fetch(client, described, 1)
    return (ledger[0] if ledger else None), landing_rows


BATCH_ID = re.compile(r"(\d{8}T\d{6}Z)_(\d{8}T\d{6}Z)_r(\d+)")


def feed_batches(s3, bucket: str, feed: str, start, end) -> list[Batch]:
    """Return the latest committed revision of each feed day starting in [start, end)."""
    prefix = f"manifests/ingestion/s3/{feed}/batch_id="
    request = {"Bucket": bucket, "Prefix": prefix, "MaxKeys": 1000}
    latest = {}
    while True:
        page = s3.list_objects_v2(**request)
        for item in page.get("Contents", []):
            batch_id = item["Key"].removeprefix(prefix).removesuffix(".json")
            if (match := BATCH_ID.fullmatch(batch_id)) is None:
                continue
            first, last = (
                datetime.strptime(value, "%Y%m%dT%H%M%SZ").replace(tzinfo=UTC)
                for value in match.groups()[:2]
            )
            if start <= first < end:
                latest[first, last] = max(latest.get((first, last), 0), int(match[3]))
        if not page.get("IsTruncated"):
            break
        request["ContinuationToken"] = page["NextContinuationToken"]
    return [
        Batch("s3", feed, first, last, revision)
        for (first, last), revision in sorted(latest.items())
    ]


def load_batch(s3, bucket: str, client, warehouse: Warehouse, batch: Batch) -> dict:
    """Load the committed batch once and return the reconciled counts."""
    manifest = read_manifest(s3, bucket, batch)
    if manifest is None:
        raise BatchConflict(f"{batch.batch_id} has no committed manifest to load")
    verify_files(s3, bucket, manifest)
    manifest_sha = s3.head_object(
        Bucket=bucket, Key=batch.manifest_key, ChecksumMode="ENABLED"
    )["ChecksumSHA256"]
    name = f"{batch.table}-{batch.batch_id.lower()}"
    counts = {"manifest_rows": manifest["rows"], "staged_rows": None}
    if "columns" in manifest:
        tables = landing_tables(batch.table, manifest["columns"])
        run(client, warehouse, tables, f"tables-{name}")

    recorded, landing_rows = read_ledger(client, warehouse, batch, f"check-{name}")
    if recorded is not None:
        if recorded[0] != manifest_sha:
            raise BatchConflict(
                "The ledger records a different manifest for this batch"
            )
        if recorded[1] != landing_rows:
            raise WarehouseError(
                f"Landing holds {landing_rows} rows for this batch "
                f"but the ledger records {recorded[1]}"
            )
        return {"status": "reused", **counts, "landing_rows": landing_rows}

    copy_manifest = prepare_load(s3, bucket, batch, manifest)
    staged = run(
        client,
        warehouse,
        stage_statements(batch, bucket, copy_manifest),
        f"stage-{name}",
    )
    ((counts["staged_rows"],),) = fetch(client, staged, 3)
    if counts["staged_rows"] != manifest["rows"]:
        raise WarehouseError(
            f"Staged {counts['staged_rows']} rows but the manifest lists "
            f"{manifest['rows']}. Nothing was merged. {stage_table(batch)} is kept."
        )

    run(
        client,
        warehouse,
        merge_statements(batch, manifest["rows"], manifest_sha),
        f"merge-{name}",
    )
    recorded, landing_rows = read_ledger(client, warehouse, batch, f"verify-{name}")
    if recorded is None or landing_rows != counts["staged_rows"]:
        raise WarehouseError("The merge did not record the expected rows")
    return {"status": "loaded", **counts, "landing_rows": landing_rows}
