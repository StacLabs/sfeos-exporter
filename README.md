# sfeos-exporter

  <img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/sfeos.png" width=1000>


Standalone GeoParquet/FlatGeobuf/NDJSON export worker for SFEOS and other OpenSearch/Elasticsearch STAC backends.

## Sponsors & Supporters

The following organizations have contributed time and/or funding to support the development of this project:

<p>
<a href="https://healy-hyperspatial.github.io/"><img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/hh-logo-blue.png" alt="Healy Hyperspatial" height="70" hspace="15" vspace="10"></a>
<a href="https://cloudferro.com/"><img src="https://raw.githubusercontent.com/stac-utils/stac-fastapi-elasticsearch-opensearch/refs/heads/main/assets/cloudferro-logo.png" alt="CloudFerro" height="75" hspace="15" vspace="10"></a>
</p>

## Contents

- [Quick start](#quick-start)
- [Installing from PyPI](#installing-from-pypi)
- [Development](#development)
- [Running with Docker Compose](#running-with-docker-compose)
- [Security](#security)
- [Logging](#logging)
- [Metrics](#metrics)
- [Architecture](#architecture)
- [Format fidelity](#format-fidelity)
- [Integration sketch (SFEOS, stac-os-rs, stac-server)](#integration-sketch-sfeos-stac-os-rs-stac-server)

## Quick start

```bash
uv sync
uv run uvicorn sfeos_exporter.main:app --reload --port 8001
```

## Installing from PyPI

```bash
pip install sfeos-exporter
sfeos-exporter   # serves on 0.0.0.0:8001 with a single worker
```

equivalent to `uvicorn sfeos_exporter.main:app --host 0.0.0.0 --port 8001`. Run a
single process — job deduplication, the on-disk freshness cache, and `/metrics` are
in-process (see [Architecture](#architecture)).

The first `parquet`/`fgb` export downloads DuckDB's `spatial` extension, so a
pip-installed deployment needs network egress on first use. For offline installs,
pre-warm the extension cache:

```bash
python -c "import duckdb; con = duckdb.connect(); con.execute('INSTALL spatial; LOAD spatial;')"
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

## Security

The exporter has **no authentication** — it is designed to sit behind a trusted STAC API
on a private network. Only `/exports/*` (the content-addressed download and status
routes) should be reachable by clients — the 64-hex `query_hash` acts as an unguessable
capability token. `/internal/*`, `/metrics`, and `/healthz` are internal-only and must
not be exposed publicly. When proxying `/exports/*` under the STAC API's origin, pass
`Range`/`Content-Range`/`ETag`/`Cache-Control` through unmodified and do not buffer
responses — GeoParquet/FlatGeobuf readers issue real range requests.
`verify_query_hash` provides request integrity (rejecting payloads that don't match
their declared `query_hash`), not authorization.

## Logging

All logs go to stderr at `LOG_LEVEL` (default `INFO`) with UTC ISO-8601 timestamps.
Every HTTP request produces one access line — method, path, status, duration, client —
carrying an `X-Request-ID` propagated from the caller (or generated) and echoed back on
the response, so an upstream SFEOS call can be traced through the exporter and its
background jobs. Export lifecycle events include `query_hash`, `format`, `item_count`,
`file_size_bytes`, and `duration_ms` as structured fields.

Set `LOG_FORMAT=json` for single-line JSON records (`ts`, `level`, `logger`, `msg`,
`request_id`, plus any extra fields and formatted exceptions) for log aggregation stacks.

## Metrics

`GET /metrics` exposes Prometheus text format. HTTP request metrics mirror SFEOS's
naming — `/healthz` and `/metrics` are excluded:

- `http_requests_total{method,handler,status}` — `handler` is the route template,
  `status` a class like `2xx`/`4xx`/`5xx`
- `http_request_duration_seconds{method,handler}`
- `http_requests_inprogress{method}`

Exporter-specific metrics:

- `export_jobs_total{format,state}` — jobs by terminal state (ready/failed/cancelled)
- `export_duration_seconds{format,state}` — build duration histogram by terminal state
- `export_items_total{format}` — STAC items written
- `export_file_size_bytes{format}` — output size histogram
- `export_active_jobs{state}` — queued/running gauge
- `db_request_duration_seconds{operation,status}` — ES/OS request latency
  (`count`, `open_pit`, `page_search`, `close_pit`, `detect_flavor`) and error rate

Item and size metrics are recorded for successful builds only; duration is recorded per
terminal state, so slow failures are visible too.

Labels stay low-cardinality by design (`query_hash` is never a label). The registry is
per-process — see the single-worker note under [Architecture](#architecture).

Example alerting rules (down-instance detection, export failure rate, queue saturation,
backend latency/errors) ship in [`deploy/alerts.yaml`](deploy/alerts.yaml).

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
- **DuckDB materialization** — for `parquet` and `fgb`, documents stream to a staged NDJSON file, then `COPY (SELECT * FROM read_ndjson_auto(...)) TO ...` runs in a worker thread via `asyncio.to_thread` so the event loop stays free. DuckDB infers the schema directly from JSON. `parquet` loads the `spatial` extension and converts GeoJSON geometry to a `GEOMETRY` column written with `GEOPARQUET_VERSION 'BOTH'` — the native Parquet `GEOMETRY` logical type plus GeoParquet v1 `geo` kv metadata — so both GeoParquet 1.x- and 2.0-aware readers can consume the files while `properties` stays a struct column. `fgb` writes through the GDAL driver with `ST_GeomFromGeoJSON`, a spatial index (dropped when any item has `geometry: null`), `properties` flattened into typed columns, and `assets`/`links` serialized as JSON strings. `ndjson` skips DuckDB entirely — pure `orjson` streaming. See [Format fidelity](#format-fidelity) for per-format caveats. Every format writes to `*.tmp` then `os.replace`, so downloads never observe a partial file. `duckdb_threads`, `duckdb_memory_limit`, and the spill directory (`export_dir/.duckdb_tmp`) are configurable.
- **Serving** — `GET /exports/{query_hash}.{ext}` supports HTTP `Range` requests (single- and multi-range, what GeoParquet/FlatGeobuf readers use to fetch row groups over HTTP), `ETag` conditional requests, and `Cache-Control` derived from the remaining TTL.
- **Lifecycle** — a semaphore caps `export_max_concurrent` jobs; a 30s sweeper evicts expired registry entries and deletes stale export/`.tmp`/`.stage`/`.meta` artifacts older than `export_ttl_secs`, skipping files belonging to active jobs.
- **Single process** — job deduplication (singleflight), the on-disk freshness cache, and the metrics registry are all in-process, so run **one uvicorn worker** (`--workers 1`, the default). Replicas behind a load balancer still work — content-addressed filenames make duplicate exports idempotent, just wasteful — but shared dedup, accurate queue gauges, and meaningful `/metrics` require one process or `prometheus_client` multiprocess mode.

## Format fidelity

Round-trip fidelity is pinned by `tests/test_e2e_export.py::test_export_round_trip_fidelity`, which deep-compares each format's file contents against the input documents leaf-by-leaf. Per format:

- **`ndjson`** — verbatim `orjson` passthrough; lossless apart from the declared `normalization` strips.
- **`parquet`** — DuckDB type-infers the staged NDJSON into typed columns and structs; nested `properties`, `assets`, `links`, arrays and scalars are preserved. Datetimes become `TIMESTAMP WITH TIME ZONE`, integers `BIGINT`, floats `DOUBLE`. Struct schemas are unified across the file, so keys absent from an item read back as `NULL` — absent and `null` are indistinguishable. `geometry: null` items are preserved.
- **`fgb`** — GDAL flattens `properties` into dotted leaf columns (`properties.eo:cloud_cover`); lists and dicts nested inside `properties` are stored as JSON text, `assets`/`links` as `assets_json`/`links_json` text columns, and every row gains an `OGC_FID`. Columns are layer-wide, so keys absent from an item read back empty. Datetimes become naive `TIMESTAMP` (written/read as UTC).
  - **`geometry: null`**: GDAL cannot build a spatial index over a layer containing null geometries, so when any item in the export has `geometry: null` the whole file is written with `SPATIAL_INDEX=NO` (a warning is logged) instead of failing the export.
  - **Known limitation**: a `properties` key that is `null` in *every* exported item produces a `"NULL"`-typed column GDAL cannot map and fails the export. Avoid exporting collections whose items all carry a `null` property.
  - Note: DuckDB's `ST_Read` cannot read FlatGeobuf layers containing null geometries (reader-side limitation); GDAL-based readers such as pyogrio/QGIS read them fine.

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
