import copy
import hashlib
import json
import math
import re
import tempfile
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path

import duckdb
import numpy as np
import orjson
import pytest
from fastapi.testclient import TestClient
from pyogrio.raw import read as read_fgb

from sfeos_exporter.db import normalize_source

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


RICH_DOCS = [
    {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "rich-1",
        "geometry": {"type": "Polygon", "coordinates": [[[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]]]},
        "bbox": [0, 0, 4, 4],
        "collection": "test-col",
        "stac_extensions": ["https://stac-extensions.github.io/eo/v1.0.0/schema.json"],
        "bbox_shape": {"type": "Polygon", "coordinates": [[[0, 0], [4, 0], [4, 4], [0, 4], [0, 0]]]},
        "properties": {
            "datetime": "2026-01-01T12:34:56Z",
            "start_datetime": "2026-01-01T00:00:00Z",
            "title": "Test Item",
            "eo:cloud_cover": 23.5,
            "count": 7,
            "flag": True,
            "nested": {"a": 1, "b": "x", "deep": {"c": [1, 2, 3]}},
            "tags": ["alpha", "beta"],
            "bands": [{"name": "red", "center": 0.665}, {"name": "nir", "center": 0.842}],
        },
        "links": [
            {"rel": "self", "href": "http://example/rich-1"},
            {"rel": "collection", "href": "http://example/col"},
            {"rel": "alternate", "href": "s3://bucket/rich-1.json", "type": "application/json"},
        ],
        "assets": {
            "thumbnail": {
                "href": "http://example/thumb.png",
                "type": "image/png",
                "roles": ["thumbnail"],
                "file:size": 12345,
            },
        },
    },
    {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "rich-2",
        "geometry": {"type": "Point", "coordinates": [1, 2]},
        "bbox": [1, 2, 1, 2],
        "collection": "test-col",
        "properties": {"datetime": "2026-06-30T23:59:59Z"},
        "links": [{"rel": "self", "href": "http://example/rich-2"}],
        "assets": {},
    },
    {
        "type": "Feature",
        "stac_version": "1.0.0",
        "id": "rich-3",
        "geometry": None,
        "bbox": None,
        "collection": "test-col",
        "properties": {"datetime": "2026-06-30T23:59:59Z"},
        "links": [],
        "assets": {},
    },
]

_DT_RE = re.compile(r"^\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}")


def _canon(value):
    """Normalize values for cross-format comparison: datetimes to UTC ISO
    strings, None-valued dict keys dropped (parquet/fgb structs can't
    distinguish absent from null)."""
    if isinstance(value, dict):
        return {k: _canon(v) for k, v in value.items() if v is not None}
    if isinstance(value, list):
        return [_canon(v) for v in value]
    if isinstance(value, datetime):
        if value.tzinfo is None:
            value = value.replace(tzinfo=UTC)
        return value.astimezone(UTC).isoformat()
    if isinstance(value, str) and _DT_RE.match(value):
        try:
            dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
        except ValueError:
            return value
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        return dt.astimezone(UTC).isoformat()
    return value


def _flatten(prefix: str, value, out: dict) -> None:
    """Flatten nested dicts into dotted leaf paths matching fgb columns.
    Lists and scalars (incl. dicts inside lists) stay leaf values."""
    if isinstance(value, dict):
        for k, v in value.items():
            _flatten(f"{prefix}.{k}", v, out)
    else:
        out[prefix] = value


def _scalar(value):
    """Convert pyogrio's numpy values to native python (NaT/NaN -> None)."""
    if isinstance(value, np.generic):
        if value.dtype.kind == "M" and np.isnat(value):
            return None
        value = value.item()
    if isinstance(value, float) and math.isnan(value):
        return None
    if isinstance(value, bytes):
        return value.decode()
    return value


def _maybe_json(value):
    if isinstance(value, str):
        stripped = value.strip()
        if stripped[:1] in ("[", "{"):
            try:
                return json.loads(stripped)
            except json.JSONDecodeError:
                pass
    return value


def _verify_fidelity(file_path: str, fmt: str, expected_docs: list[dict]) -> None:
    """Deep-compare exported file contents against the docs the writer was fed."""
    expected = {d["id"]: _canon(d) for d in expected_docs}

    if fmt == "ndjson":
        actual = {}
        for line in Path(file_path).read_bytes().splitlines():
            doc = orjson.loads(line)
            actual[doc["id"]] = _canon(doc)
        assert actual == expected
        return

    con = duckdb.connect()
    try:
        con.execute("LOAD spatial")
        if fmt == "parquet":
            cols = [r[0] for r in con.execute(f"DESCRIBE SELECT * FROM read_parquet('{file_path}')").fetchall()]
            geom_col = "geometry"
            select = f"ST_AsGeoJSON({geom_col}) AS {geom_col}, * EXCLUDE ({geom_col})"
            rows = con.execute(f"SELECT {select} FROM read_parquet('{file_path}')").fetchall()
            out_cols = [geom_col] + [c for c in cols if c != geom_col]
            actual = {}
            for row in rows:
                doc = dict(zip(out_cols, row, strict=False))
                doc[geom_col] = json.loads(doc[geom_col]) if doc[geom_col] is not None else None
                actual[doc["id"]] = _canon(doc)
            assert actual == expected
        elif fmt == "fgb":
            # duckdb ST_Read can't read FGB layers containing NULL geometries,
            # so read with pyogrio (real GDAL consumer path) instead.
            meta, _, geoms, field_arrays = read_fgb(file_path)
            cols = list(meta["fields"])
            actual_rows = [
                dict(zip(["geom", *cols], [geoms[i]] + [_scalar(a[i]) for a in field_arrays], strict=False))
                for i in range(len(geoms))
            ]
            assert {r["id"] for r in actual_rows} == set(expected)
            for row in actual_rows:
                doc = expected[row["id"]]
                leaves: dict = {}
                for key, value in doc.items():
                    if key == "geometry":
                        continue
                    if key in ("assets", "links"):
                        leaves[key] = value
                        continue
                    _flatten(key, value, leaves)
                seen: set = set()
                for col, value in row.items():
                    if col == "geom":
                        if value is None:
                            assert doc.get("geometry") is None
                            continue
                        got_geom = con.execute(
                            "SELECT ST_AsGeoJSON(ST_GeomFromWKB(?::BLOB))", [bytes(value)]
                        ).fetchone()[0]
                        assert _canon(json.loads(got_geom)) == _canon(doc.get("geometry"))
                        continue
                    path = {"assets_json": "assets", "links_json": "links"}.get(col, col)
                    got = _maybe_json(value)
                    if path in leaves:
                        seen.add(path)
                        assert _canon(got) == _canon(leaves[path]), f"{row['id']}:{path}"
                    else:
                        # layer-wide column absent from this doc must read back empty
                        assert got in (None, "", [], {}), f"{row['id']}:{col} unexpectedly {got!r}"
                missing = set(leaves) - seen
                assert not missing, f"{row['id']}: fgb dropped leaves {missing}"
    finally:
        con.close()


@pytest.mark.parametrize("fmt", ["parquet", "fgb", "ndjson"])
def test_export_round_trip_fidelity(monkeypatch, fmt):
    """Every leaf of every doc must survive the export pipeline — modulo the
    declared normalization strips and each format's documented reshaping."""
    strips_root = ["bbox_shape"]
    strips_rels = ["self", "root", "parent", "collection"]
    expected = [normalize_source(copy.deepcopy(d), strips_root, strips_rels) for d in RICH_DOCS]

    with tempfile.TemporaryDirectory() as tmp:
        monkeypatch.setenv("EXPORT_DIR", tmp)
        monkeypatch.setenv("VERIFY_QUERY_HASH", "true")
        monkeypatch.setenv("DB_FLAVOR", "elasticsearch")

        from sfeos_exporter.hashing import compute_query_hash
        from sfeos_exporter.main import create_app

        app = create_app()
        docs = iter(expected)

        async def fake_count(indices, query):
            return len(expected)

        async def fake_iterate(req, max_items):
            for doc in docs:
                yield doc

        with TestClient(app) as client:
            app.state.db.count = fake_count
            app.state.db.iterate_sources = fake_iterate

            payload = _payload(fmt, "")
            payload["normalization"]["strip_root_fields"] = strips_root
            payload["normalization"]["strip_link_rels"] = strips_rels
            payload["query_hash"] = compute_query_hash(payload)

            res = client.post("/internal/v1/exports", json=payload)
            assert res.status_code == 200
            body = res.json()
            assert body["state"] == "ready"
            assert body["item_count"] == len(expected)

            _verify_fidelity(str(Path(tmp) / body["download_path"].rsplit("/", 1)[-1]), fmt, expected)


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
