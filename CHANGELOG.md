# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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

[unreleased]: https://github.com/StacLabs/sfeos-exporter/compare/v0.1.0...HEAD
[0.1.0]: https://github.com/StacLabs/sfeos-exporter/releases/tag/v0.1.0
