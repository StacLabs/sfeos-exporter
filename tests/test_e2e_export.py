import hashlib
import tempfile
from contextlib import contextmanager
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
    file_path = str(Path(export_dir) / filename)
    if fmt == "ndjson":
        lines = Path(file_path).read_bytes().splitlines()
        assert len(lines) == 1
        doc = orjson.loads(lines[0])
        assert doc["id"] == "item-1"
        return

    con = duckdb.connect()
    try:
        con.execute("LOAD spatial")
        if fmt == "parquet":
            keys = {row[0] for row in con.execute("SELECT key FROM parquet_kv_metadata(?)", [file_path]).fetchall()}
            assert b"geo" in keys
            geom_row = con.execute(
                "SELECT logical_type FROM parquet_schema(?) WHERE name='geometry'", [file_path]
            ).fetchone()
            assert geom_row is not None and geom_row[0] is not None
            assert "geometry" in str(geom_row[0]).lower()
            row_count = con.execute("SELECT count(*) FROM read_parquet(?)", [file_path]).fetchone()[0]
        elif fmt == "fgb":
            cols = {row[0] for row in con.execute("DESCRIBE SELECT * FROM ST_Read(?)", [file_path]).fetchall()}
            assert "properties.datetime" in cols
            assert "geom" in cols or "geometry" in cols
            row_count = con.execute("SELECT count(*) FROM ST_Read(?)", [file_path]).fetchone()[0]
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

            ranged = client.get(path, headers={"Range": "bytes=0-15"})
            assert ranged.status_code == 206
            assert ranged.headers["content-range"].startswith("bytes 0-15/")
            assert len(ranged.content) == 16

            _verify_export(tmp, path.rsplit("/", 1)[-1], fmt)

            repeat = client.post("/internal/v1/exports", json=payload)
            assert repeat.status_code == 200
            assert repeat.json()["item_count"] == 1


@contextmanager
def _app_client(monkeypatch, tmp: str):
    monkeypatch.setenv("EXPORT_DIR", tmp)
    monkeypatch.setenv("VERIFY_QUERY_HASH", "true")
    monkeypatch.setenv("DB_FLAVOR", "elasticsearch")

    from sfeos_exporter.main import create_app

    app = create_app()

    async def fake_count(indices, query):
        return 1

    async def fake_iterate(req, max_items):
        yield SAMPLE_DOC

    with TestClient(app) as client:
        app.state.db.count = fake_count
        app.state.db.iterate_sources = fake_iterate
        yield client


def test_range_edge_cases(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp, _app_client(monkeypatch, tmp) as client:
        from sfeos_exporter.hashing import compute_query_hash

        payload = _payload("ndjson", "")
        payload["query_hash"] = compute_query_hash(payload)
        res = client.post("/internal/v1/exports", json=payload)
        assert res.status_code == 200
        path = res.json()["download_path"]

        full = client.get(path)
        total = len(full.content)
        etag = full.headers["etag"]

        clamped = client.get(path, headers={"Range": f"bytes=0-{total + 9999}"})
        assert clamped.status_code == 206
        assert clamped.headers["content-range"] == f"bytes 0-{total - 1}/{total}"
        assert clamped.content == full.content

        suffix = client.get(path, headers={"Range": "bytes=-16"})
        assert suffix.status_code == 206
        assert suffix.content == full.content[-16:]

        multi = client.get(path, headers={"Range": "bytes=0-3,8-11"})
        assert multi.status_code == 206
        assert multi.headers["content-type"].startswith("multipart/byteranges")

        malformed = client.get(path, headers={"Range": "bytes=banana"})
        assert malformed.status_code == 400

        unsatisfiable = client.get(path, headers={"Range": f"bytes={total + 1}-{total + 10}"})
        assert unsatisfiable.status_code == 416
        assert unsatisfiable.headers["content-range"] == f"bytes */{total}"

        not_modified = client.get(path, headers={"If-None-Match": etag})
        assert not_modified.status_code == 304

        stale_if_range = client.get(path, headers={"Range": "bytes=0-3", "If-Range": '"stale"'})
        assert stale_if_range.status_code == 200

        ok_if_range = client.get(path, headers={"Range": "bytes=0-3", "If-Range": etag})
        assert ok_if_range.status_code == 206
        assert ok_if_range.content == full.content[:4]


def test_metrics_endpoint(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp, _app_client(monkeypatch, tmp) as client:
        from sfeos_exporter.hashing import compute_query_hash

        payload = _payload("ndjson", "")
        payload["query_hash"] = compute_query_hash(payload)
        res = client.post("/internal/v1/exports", json=payload)
        assert res.status_code == 200

        metrics = client.get("/metrics")
        assert metrics.status_code == 200
        body = metrics.text
        assert 'export_jobs_total{format="ndjson",state="ready"}' in body
        assert "export_duration_seconds_count" in body
        assert "export_items_total" in body
        assert "http_requests_total" in body


def test_request_id_propagates(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp, _app_client(monkeypatch, tmp) as client:
        res = client.get("/healthz", headers={"X-Request-ID": "upstream-req-42"})
        assert res.headers["x-request-id"] == "upstream-req-42"

        generated = client.get("/healthz")
        assert len(generated.headers["x-request-id"]) == 12

        oversized = client.get("/healthz", headers={"X-Request-ID": "x" * 500})
        assert len(oversized.headers["x-request-id"]) == 12


def test_request_validation(monkeypatch):
    with tempfile.TemporaryDirectory() as tmp:
        monkeypatch.setenv("EXPORT_DIR", tmp)
        monkeypatch.setenv("VERIFY_QUERY_HASH", "false")
        monkeypatch.setenv("DB_FLAVOR", "elasticsearch")

        from sfeos_exporter.main import create_app

        app = create_app()
        with TestClient(app) as client:
            for overrides in (
                {"indices": []},
                {"indices": ["bad/index"]},
                {"indices": ["a,b"]},
                {"max_items": 0},
                {"wait_secs": -1},
                {"wait_secs": 9999},
            ):
                payload = _payload("ndjson", "a" * 64)
                payload.update(overrides)
                res = client.post("/internal/v1/exports", json=payload)
                assert res.status_code == 422, overrides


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
