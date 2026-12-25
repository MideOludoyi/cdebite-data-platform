"""In-memory stand-ins for AWS clients shared by the tests."""

import io

from botocore.exceptions import ClientError

from cdebite.lake_batch import sha256_base64


class FakeS3:
    """Store objects in memory and honour If-None-Match the way S3 does."""

    def __init__(self, fail_on=None):
        self.objects = {}
        self.writes = []
        self.fail_on = fail_on

    def put_object(self, *, Bucket, Key, Body, ChecksumSHA256, IfNoneMatch):
        assert IfNoneMatch == "*"
        # S3 rejects an upload whose bytes do not match the supplied checksum.
        assert ChecksumSHA256 == sha256_base64(Body)
        if Key == self.fail_on:
            self.fail_on = None
            raise ConnectionError("simulated interruption")
        if Key in self.objects:
            raise ClientError({"Error": {"Code": "PreconditionFailed"}}, "PutObject")
        self.objects[Key] = Body
        self.writes.append(Key)

    def head_object(self, *, Bucket, Key, ChecksumMode):
        if Key not in self.objects:
            raise ClientError({"Error": {"Code": "404"}}, "HeadObject")
        body = self.objects[Key]
        return {"ContentLength": len(body), "ChecksumSHA256": sha256_base64(body)}

    def get_object(self, *, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key])}

    def list_objects_v2(self, *, Bucket, Prefix, MaxKeys):
        keys = sorted(k for k in self.objects if k.startswith(Prefix))[:MaxKeys]
        return {"Contents": [{"Key": k} for k in keys]}
