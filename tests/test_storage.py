"""Object storage tests: the MinIO (S3) backend, using moto's in-memory S3."""
from __future__ import annotations

import pytest
from moto import mock_aws

from ingestion.storage import LocalStore, S3Store, sha256_bytes


@pytest.fixture
def s3_settings(monkeypatch):
    monkeypatch.setenv("MINIO_ENDPOINT", "")  # moto intercepts the default AWS endpoint
    monkeypatch.setenv("MINIO_ACCESS_KEY", "test")
    monkeypatch.setenv("MINIO_SECRET_KEY", "test")
    monkeypatch.setenv("MINIO_BUCKET", "test-bucket")
    from config.settings import Settings
    s = Settings()
    object.__setattr__(s, "minio_endpoint", None)
    return s


@pytest.mark.parametrize("backend", ["s3", "local"])
def test_store_roundtrip(backend, s3_settings, tmp_path):
    with mock_aws():
        store = S3Store(s3_settings) if backend == "s3" else LocalStore(tmp_path)
        store.put_bytes("raw/a/1.json", b'{"x": 1}')
        store.put_json("raw/a/2.json", {"y": 2})
        (tmp_path / "f.txt").write_text("hello")
        store.put_file("raw/b/f.txt", tmp_path / "f.txt")
        assert store.exists("raw/a/1.json") and not store.exists("raw/a/missing.json")
        assert store.get_json("raw/a/2.json") == {"y": 2}
        assert store.list_keys("raw/a/") == ["raw/a/1.json", "raw/a/2.json"]
        dest = store.download_to("raw/b/f.txt", tmp_path / "out" / "f.txt")
        assert dest.read_text() == "hello"
        assert store.delete_prefix("raw/a/") == 2
        assert store.list_keys("raw/") == ["raw/b/f.txt"]


def test_checksum_is_stable():
    assert sha256_bytes(b"abc") == "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
