# sfeos-exporter

  <img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/sfeos.png" width=1000>


Standalone GeoParquet/FlatGeobuf/NDJSON export worker for SFEOS and other OpenSearch/Elasticsearch STAC backends.

  [![Downloads](https://static.pepy.tech/badge/stac-fastapi-core?color=blue)](https://pepy.tech/project/stac-fastapi-core)
  [![GitHub contributors](https://img.shields.io/github/contributors/stac-utils/stac-fastapi-elasticsearch-opensearch?color=blue)](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/graphs/contributors)
  [![GitHub stars](https://img.shields.io/github/stars/stac-utils/stac-fastapi-elasticsearch-opensearch.svg?color=blue)](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/stargazers)
  [![GitHub forks](https://img.shields.io/github/forks/stac-utils/stac-fastapi-elasticsearch-opensearch.svg?color=blue)](https://github.com/stac-utils/stac-fastapi-elasticsearch-opensearch/network/members)
   [![PyPI version](https://img.shields.io/pypi/v/stac-fastapi-elasticsearch.svg?color=blue)](https://pypi.org/project/stac-fastapi-elasticsearch/)
  [![STAC](https://img.shields.io/badge/STAC-1.1.0-blue.svg)](https://github.com/radiantearth/stac-spec/tree/v1.1.0)
  [![stac-fastapi](https://img.shields.io/badge/stac--fastapi-7.1.1-blue.svg)](https://github.com/stac-utils/stac-fastapi)

## Sponsors & Supporters

The following organizations have contributed time and/or funding to support the development of this project:

<p>
<a href="https://healy-hyperspatial.github.io/"><img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/hh-logo-blue.png" alt="Healy Hyperspatial" height="70" hspace="15" vspace="10"></a>
<a href="https://cloudferro.com/"><img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/cloudferro-logo.png" alt="CloudFerro" height="75" hspace="15" vspace="10"></a>
</p>

## Contents

- [Quick start](#quick-start)
- [Development](#development)
- [Running with Docker Compose](#running-with-docker-compose)
- [Architecture](#architecture)
- [Integration sketch (SFEOS, stac-os-rs, stac-server)](#integration-sketch-sfeos-stac-os-rs-stac-server)

## Quick start

```bash
uv sync
uv run uvicorn sfeos_exporter.main:app --reload --port 8001
```

## Development

```bash
uv sync            # install deps + dev group into .venv
uv run pytest      # run tests
uv run ruff check  # lint
uv lock            # regenerate uv.lock after changing deps
```

## Running with Docker Compose

`compose.yml` runs the exporter alongside a single-node OpenSearch for local development:

```bash
docker compose up --build
```

Exporter on `http://localhost:8001`, OpenSearch on `http://localhost:9200`.

Prebuilt images are published to GHCR when a `v*` release tag is pushed (e.g. `v0.1.0` → `0.1.0`, `0.1`, `latest`):

```bash
docker pull ghcr.io/staclabs/sfeos-exporter:latest
docker run -e DB_URL=http://opensearch:9200 -p 8001:8001 ghcr.io/staclabs/sfeos-exporter:latest
```

## Architecture

The exporter separates **query compilation** from **materialization and serving**. The upstream STAC API (SFEOS) compiles STAC filter/search params into native Elasticsearch/OpenSearch query DSL, computes a canonical `query_hash`, and calls `POST /internal/v1/exports`. The exporter never sees STAC filter syntax — only `{indices, query, sort, fields, normalization, format}`.

```
STAC API ──POST /internal/v1/exports──▶ count preflight ──▶ queued job (singleflight)
                                             │
             PIT + search_after paging ──▶ staged NDJSON ──▶ DuckDB COPY ──▶ atomic rename
                                             │
                              GET /exports/{query_hash}.{ext}  (HTTP Range)
```

- **Content-addressed jobs** — `compute_query_hash` canonicalizes the request payload (sorted keys, sorted-unique arrays, number normalization) into a SHA-256. Identical queries produce identical filenames, so repeated requests deduplicate through the `JobRegistry` singleflight and hit the on-disk freshness cache. `verify_query_hash` rejects payloads whose hash doesn't match.
- **Backend read** — `DBClient` opens a point-in-time and pages with `search_after` in `export_batch_size` chunks, applying `_source` include/exclude filtering (STAC-required fields are always kept) while stripping configured root fields and link rels.
- **DuckDB materialization** — for `parquet` and `fgb`, documents stream to a staged NDJSON file, then `COPY (SELECT * FROM read_ndjson_auto(...)) TO ...` runs in a worker thread via `asyncio.to_thread` so the event loop stays free. DuckDB infers the schema directly from JSON. `parquet` loads the `spatial` extension and converts GeoJSON geometry to a `GEOMETRY` column written with `GEOPARQUET_VERSION 'BOTH'` — the native Parquet `GEOMETRY` logical type plus GeoParquet v1 `geo` kv metadata — so both GeoParquet 1.x- and 2.0-aware readers can consume the files while `properties` stays a struct column. `fgb` writes through the GDAL driver with `ST_GeomFromGeoJSON`, a spatial index, `properties` flattened into typed columns, and `assets`/`links` serialized as JSON strings. `ndjson` skips DuckDB entirely — pure `orjson` streaming. Every format writes to `*.tmp` then `os.replace`, so downloads never observe a partial file. `duckdb_threads`, `duckdb_memory_limit`, and the spill directory (`export_dir/.duckdb_tmp`) are configurable.
- **Serving** — `GET /exports/{query_hash}.{ext}` supports single-range HTTP `Range` requests (what GeoParquet/FlatGeobuf readers use to fetch row groups over HTTP), `ETag`, and `Cache-Control` derived from the remaining TTL.
- **Lifecycle** — a semaphore caps `export_max_concurrent` jobs; a 30s sweeper evicts expired registry entries and deletes stale export/`.tmp`/`.stage` artifacts older than `export_ttl_secs`, skipping files belonging to active jobs.

## Integration sketch (SFEOS, stac-os-rs, stac-server)

```python
import httpx
from sfeos_exporter.hashing import compute_query_hash


async def export_redirect(exporter_url: str, public_base: str, payload: dict):
    payload = {
        **payload,
        "schema_version": 1,
        "fields": payload.get("fields", {"include": [], "exclude": []}),
        "normalization": payload.get(
            "normalization",
            {"strip_root_fields": ["bbox_shape"], "strip_link_rels": ["self", "root", "parent", "collection"]},
        ),
    }
    payload["query_hash"] = compute_query_hash(payload)

    async with httpx.AsyncClient() as client:
        resp = await client.post(f"{exporter_url}/internal/v1/exports", json=payload)

    body = resp.json()
    if resp.status_code == 200 and body["state"] == "ready":
        return 303, {"Location": f"{public_base}{body['download_path']}"}
    if resp.status_code == 202:
        return 202, {
            "Location": f"{public_base}{body['status_path']}?redirect=true",
            "Retry-After": "5",
        }
    return resp.status_code, body
```
