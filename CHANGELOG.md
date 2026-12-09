# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.3.2] - 2026-12-09

### Added

- PyPI publishing: `publish.yml` releases `sfeos-exporter` wheels on `v*` tags
  or workflow_dispatch, and a `sfeos-exporter` console script entry point so
  pip installs run without uvicorn on the command line
- `STAC_INDEX_ASSETS` support: when `assets` is stored as SFEOS's `es_key`
  array (not valid STAC — detected automatically, no protocol flag needed),
  `apply_asset_fields` rebuilds the `{name: {...}}` dict during
  normalization. All `assets.*` include/exclude paths are applied
  client-side rather than sent to the engine — in array mode an engine
  path like `assets.href` would strip `href` from every asset entry
  instead of dropping an asset by name. Glob asset names
  (`assets.thumb*`), per-asset fields (`assets.*.href`) and nested dotted
  paths (`assets.NAME.a.b`) are supported, matching engine `simpleMatch`
  semantics (`*` is the only wildcard)

### Fixed

- `fields.exclude` no longer drops `collection`, `stac_extensions` and other
  root fields ([#10](https://github.com/StacLabs/sfeos-exporter/issues/10)):
  with no explicit `fields.include`, `_source` now sends only `excludes`
  instead of an includes allow-list. When `include` is given, the
  required-roots union now also keeps `collection` and `stac_extensions`
- Missing indices no longer fail exports
  ([#11](https://github.com/StacLabs/sfeos-exporter/issues/11)): `_count` and
  PIT open pass `ignore_unavailable=true`, matching `_search` semantics — a
  request naming a nonexistent index returns `EmptyResultSet` instead of a
  backend 404, and a mix of existing and missing indices exports the
  existing ones
- FGB and GeoParquet exports no longer fail when `fields.exclude` (or
  `normalization.strip_root_fields`) removes `id`, `geometry`, `assets` or
  `links` ([#13](https://github.com/StacLabs/sfeos-exporter/issues/13)): the
  writer now binds only columns actually present in the staged NDJSON — a
  `Binder Error` used to surface as `ExportFailed`/502. Geometry-less FGB
  exports write attribute-only layers with no spatial index
- `compose.yml` OpenSearch no longer exits on startup
  ([#12](https://github.com/StacLabs/sfeos-exporter/issues/12)): dropped
  `plugins.security.disabled`, which the 3.x entrypoint maps to the same
  setting as `DISABLE_SECURITY_PLUGIN` ("setting already set"); the env var
  alone disables security on both 2.x and 3.x images

## [0.3.1] - 2026-12-09

### Added

- `test_export_round_trip_fidelity` — end-to-end round-trip test that
  deep-compares every exported file's contents against the input documents
  leaf-by-leaf for all three formats: exact document equality for `ndjson`,
  struct/list/scalar equality for `parquet` (datetimes compared as instants,
  `TIMESTAMP WITH TIME ZONE`), and a bidirectional leaf-column check for `fgb`
  (flattened `properties.*` columns, `assets_json`/`links_json` text columns,
  layer-wide empty columns for absent keys). The FlatGeobuf side reads through
  pyogrio rather than DuckDB `ST_Read`, which cannot read layers containing
  NULL geometries — the same GDAL path real consumers use. New dev dependency:
  `pyogrio>=0.8.0`
- `## Format fidelity` README section documenting per-format round-trip
  guarantees and caveats
- `BACKEND` is accepted as an alias for `DB_FLAVOR` (`elasticsearch` /
  `opensearch` / `auto`), matching the env name SFEOS uses for the same setting

### Fixed

- FlatGeobuf exports no longer fail on items with `geometry: null` (legal
  STAC): GDAL cannot build a spatial index over a layer containing null
  geometries, so `_build_fgb` now detects them up front and writes the file
  with `SPATIAL_INDEX=NO`, logging a warning, instead of erroring on
  `ICreateFeature`. A known remaining limitation — a `properties` key that is
  `null` in every exported item still fails the FGB build — is documented in
  the README
- `compose.yml` now also sets `DISABLE_SECURITY_PLUGIN: "true"` so pinning
  `OPENSEARCH_VERSION` to a pre-2.12/2.x image actually disables the security
  plugin (`plugins.security.disabled` alone is ignored there, leaving the dev
  stack rejecting unauthenticated requests)

## [0.3.0] - 2026-12-07

### Added

- Request-logging middleware: one access line per HTTP request (method, path,
  status, duration, client host) with an `X-Request-ID` propagated from the
  caller — sanitized to printable ASCII (max 128 chars, regenerated otherwise) —
  or generated per request and echoed on the response; the same ID is attached
  to every log record (including spawned export-job logs) via a `request_id`
  context field
- `LOG_LEVEL` and `LOG_FORMAT` settings; `LOG_FORMAT=json` emits single-line
  JSON records (UTC ISO-8601 `ts`, `level`, `logger`, `msg`, `request_id`, all
  `extra` fields, formatted exceptions) for log aggregation stacks. uvicorn's
  loggers are routed through the same handler for a uniform format
- Structured `extra` fields on export lifecycle logs (`query_hash`, `format`,
  `estimated_items`, `item_count`, `file_size_bytes`, `duration_ms`) and on
  queue-full/hash-mismatch warnings
- DuckDB's internal log buffer is drained after each Parquet/FlatGeobuf build
  and re-emitted through Python logging (`sfeos_exporter.duckdb` logger,
  `DUCKDB_LOG_LEVEL` to control verbosity), so GDAL/spatial diagnostics land in
  the same structured stream with the job's `query_hash` and `request_id`
- `GET /metrics` Prometheus endpoint: SFEOS-compatible HTTP metrics
  (`http_requests_total`, `http_request_duration_seconds`,
  `http_requests_inprogress`) labeled by route template and status class, plus
  exporter metrics — `export_jobs_total{format,state}`,
  `export_duration_seconds{format,state}`, `export_items_total`,
  `export_file_size_bytes`, and an `export_active_jobs` queue gauge
- `db_request_duration_seconds{operation,status}` histogram around every
  ES/OS call (count, open_pit, page_search, close_pit, detect_flavor) for
  backend latency/error observability
- `deploy/alerts.yaml` — example Prometheus alerting rules: instance down,
  export failure rate, queue saturation, backend p95 latency and error rate

### Changed

- `export_duration_seconds` is now labeled by terminal state and observed on
  failure/cancellation too, so slow failed builds are visible
- `DUCKDB_LOG_LEVEL` now defaults to `WARN` — `INFO` captured DuckDB's QueryLog
  and re-emitted every SQL statement per export
- Cached (disk-hit) export statuses report the real `item_count`, persisted to a
  `{hash}.{ext}.meta` sidecar at build time and swept with other stale artifacts

### Fixed

- `X-Request-ID` is now echoed on unhandled-exception 500 responses — the
  middleware emits a minimal 500 before re-raising so the header is applied
  before `ServerErrorMiddleware` logs the traceback
- Removed a dead `validate_query_hash` call in the export route (pydantic's
  `Field(pattern)` returns 422 before it could run) and a duplicate filename
  check in the download route

## [0.2.0] - 2026-12-05

### Added

- Structured logging across the export lifecycle (job start/ready/failed,
  sweeper actions, DB flavor detection and probe retries)
- Real `progress_pct`/`item_count` reporting while a job is running
- `ETag` conditional requests (`If-None-Match` → 304, `If-Range`), and
  `Content-Disposition` on export downloads
- Request validation for `indices` (non-empty, safe characters), `max_items`
  (`> 0`), and `wait_secs` (`0–300`)
- Sweeper now also removes orphaned DuckDB spill files under `.duckdb_tmp`
- Startup retries the DB flavor probe (5 attempts, 2s apart) instead of failing
  immediately; in-flight export tasks are cancelled and drained on shutdown
- `.dockerignore` and a complete `openapi-internal-v1.yaml`

### Fixed

- `Range` requests whose `end` exceeds file size are now clamped per RFC 9110
  (206) instead of returning 416 — fixes interop with GeoParquet readers that
  over-request tail bytes
- Range serving now delegates to `FileResponse`: responses stream in chunks
  (optionally via `sendfile`) instead of buffering the whole range in memory
  on the event loop, and multi-range requests get a proper
  `multipart/byteranges` 206 instead of 416
- `db.count` preflight failures now return a structured `BackendError` 502
  instead of a bare 500
- `canonical_hash_payload` no longer raises `KeyError` when `max_items` is
  omitted client-side (defaults to 500000, matching the request model)
- Disk-full detection uses `errno.ENOSPC` instead of string matching; cancelled
  export tasks transition to `ExportCancelled` instead of being stuck `running`

### Changed

- GeoParquet exports now write `GEOPARQUET_VERSION 'BOTH'`: the geometry column carries
  the native Parquet `GEOMETRY` logical type alongside GeoParquet v1 `geo` kv metadata,
  so both GeoParquet 1.x- and 2.0-aware readers can consume the files
- Minimum DuckDB version raised to `>=2.0.0` (required for the `GEOPARQUET_VERSION`
  copy option)

## [0.1.0] - 2026-12-04

Initial release.

### Added

- `POST /internal/v1/exports` — content-addressed export jobs with singleflight
  deduplication (200 ready / 202 pending + `Retry-After`), `query_hash` SHA-256
  verification, and structured error codes (`HashMismatch`, `EmptyResultSet`,
  `ItemLimitExceeded`, `QueueFull`, `ExportFailed`, `DiskFull`)
- `GET /internal/v1/exports/{query_hash}` status and `GET /exports/{hash}/status`
  with `?redirect=true` 303 redirect when the export is ready
- `GET`/`HEAD /exports/{filename}` with single-range HTTP `Range` support (206/416),
  real `Content-Type`, `ETag`, and TTL-derived `Cache-Control` for remote
  GeoParquet/FlatGeobuf readers
- GeoParquet output via DuckDB `spatial` (GeoJSON → `GEOMETRY`, ZSTD compression,
  `geo` kv metadata), FlatGeobuf output via the GDAL driver (spatial index, flattened
  `properties`, JSON-serialized `assets`/`links`), and streaming NDJSON via `orjson`
- Elasticsearch/OpenSearch backend reads using point-in-time + `search_after` paging
  with `_source` filtering and configurable field/link normalization
- Export lifecycle management: concurrency semaphore, TTL-based job eviction, and a
  background sweeper for stale artifacts that skips active jobs
- Dockerfile and `compose.yml` (exporter + single-node OpenSearch for local dev);
  container images published to `ghcr.io/staclabs/sfeos-exporter` on `v*` tags

[unreleased]: https://github.com/StacLabs/sfeos-exporter/compare/v0.3.2...HEAD
[0.3.2]: https://github.com/StacLabs/sfeos-exporter/compare/v0.3.1...v0.3.2
[0.3.1]: https://github.com/StacLabs/sfeos-exporter/compare/v0.3.0...v0.3.1
[0.3.0]: https://github.com/StacLabs/sfeos-exporter/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/StacLabs/sfeos-exporter/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/StacLabs/sfeos-exporter/releases/tag/v0.1.0
