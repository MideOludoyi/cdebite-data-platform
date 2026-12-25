"""Name, publish and reuse replayable source batches in the project lake."""

import base64
import hashlib
import json
from contextlib import closing
from dataclasses import dataclass
from datetime import datetime, timedelta
from pathlib import Path

from botocore.exceptions import ClientError

MANIFEST_VERSION = 1


class BatchConflict(RuntimeError):
    """The lake already holds different content for this batch. Use a new revision."""


@dataclass(frozen=True)
class Batch:
    """One source interval and revision. A retry must pass the same values."""

    source: str
    table: str
    start: datetime
    end: datetime
    revision: int

    def __post_init__(self):
        if any(bound.utcoffset() != timedelta(0) for bound in (self.start, self.end)):
            raise ValueError("Batch bounds must be timezone-aware UTC values")
        if self.start >= self.end:
            raise ValueError("Batch start must be before its end")
        if self.revision < 1:
            raise ValueError("Batch revisions start at 1")

    @property
    def batch_id(self) -> str:
        return f"{self.start:%Y%m%dT%H%M%SZ}_{self.end:%Y%m%dT%H%M%SZ}_r{self.revision}"

    @property
    def data_prefix(self) -> str:
        return f"raw/{self.source}/{self.table}/batch_id={self.batch_id}/"

    @property
    def manifest_key(self) -> str:
        # Audit manifests stay outside manifests/redshift/, which Redshift can read.
        return f"manifests/ingestion/{self.source}/{self.table}/batch_id={self.batch_id}.json"

    def describe(self) -> dict:
        return {
            "manifest_version": MANIFEST_VERSION,
            "batch_id": self.batch_id,
            "source": self.source,
            "table": self.table,
            "window_start": self.start.isoformat(),
            "window_end": self.end.isoformat(),
            "revision": self.revision,
        }


def sha256_base64(body: bytes) -> str:
    """Return the SHA-256 digest in the base64 form that S3 stores and returns."""
    return base64.b64encode(hashlib.sha256(body).digest()).decode("ascii")


def _error_code(error: ClientError) -> str:
    return error.response.get("Error", {}).get("Code", "")


def create_once(s3, bucket: str, key: str, body: bytes) -> bool:
    """Write only if the key is new. Return False when the key already exists."""
    try:
        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=body,
            ChecksumSHA256=sha256_base64(body),
            IfNoneMatch="*",
        )
    except ClientError as error:
        if _error_code(error) == "PreconditionFailed":
            return False
        raise
    return True


def put_identical(s3, bucket: str, key: str, body: bytes) -> None:
    """Create the object, or accept an existing one only if its bytes are identical."""
    if create_once(s3, bucket, key, body):
        return
    # An interrupted attempt may have left this object. Reuse it only if identical.
    head = s3.head_object(Bucket=bucket, Key=key, ChecksumMode="ENABLED")
    if head.get("ChecksumSHA256") != sha256_base64(body):
        raise BatchConflict(f"{key} holds different data. Use a new revision.")


def object_exists(s3, bucket: str, key: str) -> bool:
    """List the exact key, so a missing object is not reported as access denied."""
    page = s3.list_objects_v2(Bucket=bucket, Prefix=key, MaxKeys=1)
    return any(item["Key"] == key for item in page.get("Contents", []))


def read_manifest(s3, bucket: str, batch: Batch) -> dict | None:
    """Return the committed manifest, or None if this batch was never completed."""
    if not object_exists(s3, bucket, batch.manifest_key):
        return None
    response = s3.get_object(Bucket=bucket, Key=batch.manifest_key)
    with closing(response["Body"]) as body:
        manifest = json.loads(body.read())
    if manifest.get("batch_id") != batch.batch_id:
        raise BatchConflict("The committed manifest names a different batch")
    return manifest


def verify_files(s3, bucket: str, manifest: dict) -> None:
    """Confirm each listed file still has its recorded size and checksum."""
    for entry in manifest["files"]:
        head = s3.head_object(Bucket=bucket, Key=entry["key"], ChecksumMode="ENABLED")
        if (head["ContentLength"], head.get("ChecksumSHA256")) != (
            entry["bytes"],
            entry["sha256"],
        ):
            raise BatchConflict(f"{entry['key']} no longer matches its manifest")


def publish_batch(
    s3, bucket: str, batch: Batch, files: list[Path], details: dict
) -> tuple[dict, bool]:
    """Upload the data files, then the manifest that marks the batch complete.

    Return the committed manifest and whether this call was the one to commit it.
    """
    entries = []
    for number, path in enumerate(files):
        body = path.read_bytes()
        entry = {
            "key": f"{batch.data_prefix}part-{number:05d}.parquet",
            "bytes": len(body),
            "sha256": sha256_base64(body),
        }
        put_identical(s3, bucket, entry["key"], body)
        entries.append(entry)

    manifest = {**batch.describe(), **details, "files": entries}
    body = json.dumps(manifest, indent=2, sort_keys=True).encode()
    if create_once(s3, bucket, batch.manifest_key, body):
        return manifest, True

    # Another attempt committed first. Accept it only if it lists the same files.
    committed = read_manifest(s3, bucket, batch)
    if committed is None or committed["files"] != entries:
        raise BatchConflict("Another attempt committed different files")
    return committed, False
