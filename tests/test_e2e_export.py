import hashlib
import tempfile
from pathlib import Path

import duckdb
import orjson
import pytest
from fastapi.testclient import TestClient

SAMPLE_DOC = {
    "type": "Feature",
    "stac_version": "1.0.0",
    "id": "item-1",
    "geometry": {"type": "Point", "coordinates": [0, 0]},
    "bbox": [0, 0, 0, 0],
    "properties": {"datetime": "2026-01-01T00:00:00Z"},
    "links": [{"rel": "self", "href": "http://example/item-1"}],
    "assets": {},
}


def _payload(fmt: str, query_hash: str):
    return {
        "query_hash": query_hash,
        "schema_version": 1,
        "format": fmt,
        "indices": ["stac-items-*"],
        "query": {"match_all": {}},
        "sort": [{"_shard_doc": "asc"}],
        "fields": {"include": [], "exclude": []},
        "normalization": {
            "strip_root_fields": ["bbox_shape"],
            "strip_link_rels": ["self", "root", "parent", "collection"],
        },
        "max_items": 100,
        "wait_secs": 30,
    }


def _verify_export(export_dir: str, filename: str, fmt: str) -> None:
    if fmt == "ndjson":
        doc = orjson.loads(Path(export_dir, filename).read_bytes().splitlines()[0])
        assert doc["id"] == "item-1"
        return

    con = duckdb.connect()
    try:
        con.execute("LOAD spatial")
        if fmt == "parquet":
            keys = {
                row[0]
                for row in con.execute(f"SELECT key FROM parquet_kv_metadata('{export_dir}/{filename}')").fetchall()
            }
            assert b"geo" in keys
            row_count = con.execute(f"SELECT count(*) FROM read_parquet('{export_dir}/{filename}')").fetchone()[0]
        elif fmt == "fgb":
            cols = {
                row[0] for row in con.execute(f"DESCRIBE SELECT * FROM ST_Read('{export_dir}/{filename}')").fetchall()
            }
            assert "properties.datetime" in cols
            assert "geom" in cols
            row_count = con.execute(f"SELECT count(*) FROM ST_Read('{export_dir}/{filename}')").fetchone()[0]
        assert row_count == 1
    finally:
        con.close()


@pytest.mark.parametrize("fmt", ["parquet", "fgb", "ndjson"])
def test_export_and_range(monkeypatch, fmt):
    with tempfile.TemporaryDirectory() as tmp:
        monkeypatch.setenv("EXPORT_DIR", tmp)
        monkeypatch.setenv("VERIFY_QUERY_HASH", "true")
        monkeypatch.setenv("DB_FLAVOR", "elasticsearch")

        from sfeos_exporter.hashing import compute_query_hash
        from sfeos_exporter.main import create_app

        app = create_app()

        async def fake_count(indices, query):
            return 1

        async def fake_iterate(req, max_items):
            yield SAMPLE_DOC

        with TestClient(app) as client:
            app.state.db.count = fake_count
            app.state.db.iterate_sources = fake_iterate

            payload = _payload(fmt, "")
            payload["query_hash"] = compute_query_hash(payload)

            res = client.post("/internal/v1/exports", json=payload)
            assert res.status_code == 200
            body = res.json()
            assert body["state"] == "ready"
            assert body["item_count"] == 1
            path = body["download_path"]

            head = client.head(path)
            assert head.status_code == 200
            assert head.headers.get("accept-ranges") == "bytes"
            assert head.headers["content-type"].startswith(body["media_type"])
            assert int(head.headers["content-length"]) > 0

            ranged = client.get(path, headers={"Range": "bytes=0-31"})
            assert ranged.status_code == 206
            assert ranged.headers["content-range"].startswith("bytes 0-31/")
            assert len(ranged.content) == 32

            _verify_export(tmp, path.rsplit("/", 1)[-1], fmt)


def test_hash_mismatch(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        monkeypatch.setenv("EXPORT_DIR", tmp)
        monkeypatch.setenv("VERIFY_QUERY_HASH", "true")
        monkeypatch.setenv("DB_FLAVOR", "elasticsearch")

        from sfeos_exporter.main import create_app

        app = create_app()
        with TestClient(app) as client:
            payload = _payload("ndjson", hashlib.sha256(b"wrong").hexdigest())
            res = client.post("/internal/v1/exports", json=payload)
            assert res.status_code == 400
