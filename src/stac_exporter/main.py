from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path

from fastapi import FastAPI, HTTPException, Query, Request, Response

from .config import Settings
from .db import DBClient
from .hashing import compute_query_hash
from .jobs import JobRegistry
from .models import ErrorEnvelope, ExportJobStatus, ExportRequest
from .range_static import FILENAME_RE, serve_export_file
from .security import QUERY_HASH_RE, validate_query_hash
from .writer import FORMAT_DETAILS, ExportWriter

_EXPORT_TASKS: set[asyncio.Task] = set()


async def _run_export(
    registry: JobRegistry,
    writer: ExportWriter,
    db: DBClient,
    req: ExportRequest,
    effective_max_items: int,
) -> None:
    async with registry.semaphore:
        await registry.set_running(req.query_hash)
        try:
            docs = db.iterate_sources(req, effective_max_items)
            out, count = await writer.write(req.query_hash, req.format, docs)
            await registry.set_ready(req.query_hash, count, out.stat().st_size)
        except OSError as exc:
            code = "DiskWriteError"
            if "No space" in str(exc):
                code = "DiskFull"
            await registry.set_failed(req.query_hash, code, str(exc))
        except Exception as exc:
            await registry.set_failed(req.query_hash, "ExportFailed", str(exc))


def _build_status(
    query_hash: str,
    fmt: str,
    state: str,
    estimated_items: int | None,
    ttl_secs: int,
    item_count: int = 0,
    file_size_bytes: int | None = None,
) -> ExportJobStatus:
    ext, media_type = FORMAT_DETAILS[fmt]
    now = datetime.now(UTC)
    return ExportJobStatus(
        query_hash=query_hash,
        format=fmt,
        extension=ext,
        media_type=media_type,
        state=state,
        progress_pct=0 if state != "ready" else 100,
        item_count=item_count,
        estimated_items=estimated_items,
        file_size_bytes=file_size_bytes,
        download_path=f"/exports/{query_hash}.{ext}",
        status_path=f"/exports/{query_hash}/status",
        created_at=now,
        expires_at=now + timedelta(seconds=ttl_secs) if state == "ready" else None,
        retry_after_secs=None,
    )


async def _cached_status_if_fresh(
    writer: ExportWriter, query_hash: str, fmt: str, ttl_secs: int
) -> ExportJobStatus | None:
    out = writer.output_path(query_hash, fmt)
    if not out.exists():
        return None

    mtime = datetime.fromtimestamp(out.stat().st_mtime, tz=UTC)
    if datetime.now(UTC) - mtime > timedelta(seconds=ttl_secs):
        return None

    status = _build_status(
        query_hash=query_hash,
        fmt=fmt,
        state="ready",
        estimated_items=None,
        ttl_secs=ttl_secs,
        item_count=0,
        file_size_bytes=out.stat().st_size,
    )
    status.created_at = mtime
    status.expires_at = mtime + timedelta(seconds=ttl_secs)
    return status


@asynccontextmanager
async def lifespan(app: FastAPI):
    settings = Settings()
    export_dir = Path(settings.export_dir)
    await asyncio.to_thread(export_dir.mkdir, parents=True, exist_ok=True)
    await asyncio.to_thread(Path(export_dir, ".duckdb_tmp").mkdir, parents=True, exist_ok=True)

    db = DBClient(settings)
    await db.detect_flavor()

    app.state.settings = settings
    app.state.db = db
    app.state.registry = JobRegistry(settings.export_max_concurrent, settings.export_ttl_secs)
    app.state.writer = ExportWriter(settings)

    async def cleaner() -> None:
        while True:
            await asyncio.sleep(30)
            await app.state.registry.cleanup_expired()
            active = await app.state.registry.active_hashes()
            await asyncio.to_thread(
                app.state.writer.cleanup_stale_files,
                settings.export_ttl_secs,
                active,
            )

    cleaner_task = asyncio.create_task(cleaner())

    try:
        yield
    finally:
        cleaner_task.cancel()
        await db.close()


def create_app() -> FastAPI:
    app = FastAPI(title="stac-es-os-exporter", lifespan=lifespan)

    @app.get("/healthz")
    async def healthz() -> dict[str, str]:
        settings: Settings = app.state.settings
        flavor = app.state.db.flavor.value
        probe = Path(settings.export_dir) / ".healthcheck"
        probe.write_text("ok", encoding="utf-8")
        probe.unlink(missing_ok=True)
        return {"status": "ok", "db_flavor": flavor}

    @app.post("/internal/v1/exports", response_model=ExportJobStatus)
    async def create_export(req: ExportRequest, response: Response) -> ExportJobStatus:
        settings: Settings = app.state.settings
        registry: JobRegistry = app.state.registry
        writer: ExportWriter = app.state.writer
        db: DBClient = app.state.db

        try:
            validate_query_hash(req.query_hash)
        except ValueError as exc:
            raise HTTPException(status_code=400, detail=str(exc)) from exc

        if settings.verify_query_hash:
            computed = compute_query_hash(req.model_dump())
            if computed != req.query_hash:
                raise HTTPException(
                    status_code=400,
                    detail=ErrorEnvelope(code="HashMismatch", message="query_hash does not match payload").model_dump(),
                )

        effective_max_items = min(req.max_items, settings.export_max_items)
        cached = await _cached_status_if_fresh(writer, req.query_hash, req.format, settings.export_ttl_secs)
        if cached:
            return cached

        existing = await registry.get(req.query_hash)
        if existing and existing.status.state in {"queued", "running"}:
            job = existing
        else:
            queued = await registry.queued_or_running_count()
            if queued >= settings.export_max_queued:
                response.headers["Retry-After"] = "15"
                raise HTTPException(
                    status_code=503,
                    detail=ErrorEnvelope(code="QueueFull", message="Job queue full").model_dump(),
                )

            count = await db.count(req.indices, req.query)
            if count == 0:
                raise HTTPException(
                    status_code=422,
                    detail=ErrorEnvelope(code="EmptyResultSet", message="Query matched 0 items").model_dump(),
                )
            if count > settings.export_max_items:
                raise HTTPException(
                    status_code=422,
                    detail=ErrorEnvelope(
                        code="ItemLimitExceeded",
                        message="Result set exceeds configured max",
                        details={"estimated_items": count},
                    ).model_dump(),
                )

            status = _build_status(req.query_hash, req.format, "queued", count, settings.export_ttl_secs)
            job, created = await registry.get_or_create(status)
            if created:
                task = asyncio.create_task(_run_export(registry, writer, db, req, effective_max_items))
                _EXPORT_TASKS.add(task)
                task.add_done_callback(_EXPORT_TASKS.discard)

        if req.wait_secs > 0:
            try:
                await asyncio.wait_for(job.done_event.wait(), timeout=req.wait_secs)
            except TimeoutError:
                response.status_code = 202
                response.headers["Retry-After"] = "5"
                job.status.retry_after_secs = 5
                return job.status

        if job.status.state == "failed":
            if job.status.error and job.status.error.code == "DiskFull":
                response.status_code = 507
            else:
                response.status_code = 502
        elif job.status.state in {"queued", "running"}:
            response.status_code = 202
            response.headers["Retry-After"] = "5"
            job.status.retry_after_secs = 5
        return job.status

    @app.get("/internal/v1/exports/{query_hash}", response_model=ExportJobStatus)
    async def get_export_status(query_hash: str) -> ExportJobStatus:
        if not QUERY_HASH_RE.fullmatch(query_hash):
            raise HTTPException(status_code=404, detail="Not found")

        registry: JobRegistry = app.state.registry
        settings: Settings = app.state.settings
        writer: ExportWriter = app.state.writer

        job = await registry.get(query_hash)
        if job:
            return job.status

        for fmt in FORMAT_DETAILS:
            cached = await _cached_status_if_fresh(writer, query_hash, fmt, settings.export_ttl_secs)
            if cached:
                return cached

        raise HTTPException(status_code=404, detail="Not found")

    @app.get("/exports/{query_hash}/status", response_model=ExportJobStatus)
    async def public_status(
        query_hash: str, response: Response, redirect: bool = Query(default=False)
    ) -> ExportJobStatus:
        status = await get_export_status(query_hash)
        if status.state in {"queued", "running"}:
            response.headers["Retry-After"] = "5"
            return status
        if status.state == "ready" and redirect:
            response.status_code = 303
            response.headers["Location"] = status.download_path
        return status

    @app.api_route("/exports/{filename}", methods=["GET", "HEAD"])
    async def download_export(filename: str, request: Request) -> Response:
        if not FILENAME_RE.match(filename):
            raise HTTPException(status_code=404, detail="Not found")
        settings: Settings = app.state.settings
        return await serve_export_file(request, settings.export_dir, filename, settings.export_ttl_secs)

    return app


app = create_app()
