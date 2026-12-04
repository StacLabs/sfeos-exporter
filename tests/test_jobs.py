import asyncio
from datetime import UTC, datetime, timedelta

from sfeos_exporter.jobs import JobRegistry
from sfeos_exporter.models import ExportJobStatus


def _status(query_hash: str) -> ExportJobStatus:
    return ExportJobStatus(
        query_hash=query_hash,
        format="parquet",
        extension="parquet",
        media_type="application/vnd.apache.parquet",
        state="queued",
        progress_pct=0,
        item_count=0,
        estimated_items=1,
        file_size_bytes=None,
        download_path=f"/exports/{query_hash}.parquet",
        status_path=f"/exports/{query_hash}/status",
        created_at=datetime.now(UTC),
        expires_at=None,
        retry_after_secs=None,
        error=None,
    )


async def test_singleflight_get_or_create_coalesces():
    registry = JobRegistry(max_concurrent=1, ttl_secs=60)
    first, created1 = await registry.get_or_create(_status("a" * 64))
    second, created2 = await registry.get_or_create(_status("a" * 64))

    assert created1 is True
    assert created2 is False
    assert first is second


async def test_semaphore_caps_concurrency():
    registry = JobRegistry(max_concurrent=1, ttl_secs=60)
    order: list[str] = []

    async def run(name: str):
        async with registry.semaphore:
            order.append(f"start-{name}")
            await asyncio.sleep(0.01)
            order.append(f"end-{name}")

    await asyncio.gather(run("1"), run("2"))
    assert order == ["start-1", "end-1", "start-2", "end-2"]


async def test_failed_jobs_expire():
    registry = JobRegistry(max_concurrent=1, ttl_secs=60)
    job, _ = await registry.get_or_create(_status("b" * 64))
    await registry.set_failed("b" * 64, "ExportFailed", "boom")

    assert job.status.state == "failed"
    assert job.status.expires_at is not None

    await registry.cleanup_expired()
    assert await registry.get("b" * 64) is job

    job.status.expires_at = datetime.now(UTC) - timedelta(seconds=1)
    await registry.cleanup_expired()
    assert await registry.get("b" * 64) is None
