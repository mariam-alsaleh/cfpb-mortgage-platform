"""Object storage abstraction for the raw / curated / quality layers.

Two backends share one interface:
  * S3Store    - MinIO (default, used in Docker Compose)
  * LocalStore - a local folder (used by tests and offline development)

Keys always use forward slashes, e.g.
  raw/cfpb/full_load/ingest_date=2026-12-01/run_id=.../complaints.csv.zip
"""
from __future__ import annotations

import hashlib
import json
import logging
import shutil
from pathlib import Path
from typing import Iterable

from config.settings import Settings, get_settings

# urllib3 logs a harmless "MissingHeaderBodySeparatorDefect" warning (with a traceback)
# when it parses some MinIO responses to uploads. The request itself succeeds (HTTP 200),
# so we hide this specific noise and keep real errors visible.
logging.getLogger("urllib3.connection").setLevel(logging.ERROR)


def sha256_file(path: str | Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


class BaseStore:
    def put_bytes(self, key: str, data: bytes) -> None: ...
    def put_file(self, key: str, path: str | Path) -> None: ...
    def get_bytes(self, key: str) -> bytes: ...
    def exists(self, key: str) -> bool: ...
    def list_keys(self, prefix: str) -> list[str]: ...
    def delete_prefix(self, prefix: str) -> int: ...
    def download_to(self, key: str, dest: str | Path) -> Path: ...

    # convenience helpers -------------------------------------------------
    def put_json(self, key: str, obj) -> None:
        self.put_bytes(key, json.dumps(obj, indent=2, default=str).encode("utf-8"))

    def get_json(self, key: str):
        return json.loads(self.get_bytes(key).decode("utf-8"))

    def upload_dir(self, local_dir: str | Path, prefix: str) -> list[str]:
        local_dir = Path(local_dir)
        keys = []
        for path in sorted(local_dir.rglob("*")):
            if path.is_file() and not path.name.startswith(".") and not path.name.endswith(".crc"):
                key = f"{prefix.rstrip('/')}/{path.relative_to(local_dir).as_posix()}"
                self.put_file(key, path)
                keys.append(key)
        return keys

    def download_prefix(self, prefix: str, dest_dir: str | Path) -> list[Path]:
        dest_dir = Path(dest_dir)
        out = []
        for key in self.list_keys(prefix):
            rel = key[len(prefix):].lstrip("/")
            out.append(self.download_to(key, dest_dir / rel))
        return out


class LocalStore(BaseStore):
    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, key: str) -> Path:
        return self.root / key

    def put_bytes(self, key: str, data: bytes) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(data)

    def put_file(self, key: str, path: str | Path) -> None:
        dest = self._path(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(path, dest)

    def get_bytes(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def list_keys(self, prefix: str) -> list[str]:
        base = self.root
        return sorted(
            p.relative_to(base).as_posix()
            for p in base.rglob("*")
            if p.is_file() and p.relative_to(base).as_posix().startswith(prefix)
        )

    def delete_prefix(self, prefix: str) -> int:
        keys = self.list_keys(prefix)
        for key in keys:
            self._path(key).unlink()
        return len(keys)

    def download_to(self, key: str, dest: str | Path) -> Path:
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._path(key), dest)
        return dest

    def local_path(self, key: str) -> Path:
        return self._path(key)


def _drop_expect_header(request, **kwargs):
    if "Expect" in request.headers:
        del request.headers["Expect"]


class S3Store(BaseStore):
    def __init__(self, settings: Settings):
        import boto3
        from botocore.config import Config

        self.bucket = settings.bucket
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.minio_endpoint,
            aws_access_key_id=settings.minio_access_key,
            aws_secret_access_key=settings.minio_secret_key,
            region_name="us-east-1",
            config=Config(signature_version="s3v4", retries={"max_attempts": 5, "mode": "standard"}),
        )
        # boto3 sends "Expect: 100-continue" when uploading from a file. With the MinIO
        # build we run, the interim "100 Continue" reply confuses urllib3: every upload
        # then waits ~30 s and logs a MissingHeaderBodySeparatorDefect traceback, although
        # MinIO stored the object (HTTP 200). Dropping the header removes the delay.
        self.client.meta.events.register("before-send.s3", _drop_expect_header)
        self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        existing = [b["Name"] for b in self.client.list_buckets().get("Buckets", [])]
        if self.bucket not in existing:
            self.client.create_bucket(Bucket=self.bucket)

    def put_bytes(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def put_file(self, key: str, path: str | Path) -> None:
        self.client.upload_file(str(path), self.bucket, key)

    def get_bytes(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def exists(self, key: str) -> bool:
        from botocore.exceptions import ClientError

        try:
            self.client.head_object(Bucket=self.bucket, Key=key)
            return True
        except ClientError:
            return False

    def list_keys(self, prefix: str) -> list[str]:
        keys: list[str] = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(obj["Key"] for obj in page.get("Contents", []))
        return sorted(keys)

    def delete_prefix(self, prefix: str) -> int:
        keys = self.list_keys(prefix)
        for i in range(0, len(keys), 1000):
            batch: Iterable[dict] = [{"Key": k} for k in keys[i : i + 1000]]
            self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": list(batch)})
        return len(keys)

    def download_to(self, key: str, dest: str | Path) -> Path:
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket, key, str(dest))
        return dest


def get_store(settings: Settings | None = None) -> BaseStore:
    settings = settings or get_settings()
    if settings.storage_backend == "local":
        return LocalStore(settings.local_storage_root)
    return S3Store(settings)
