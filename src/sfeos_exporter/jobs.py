from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

from .metrics import EXPORT_ACTIVE_JOBS
from .models import ErrorEnvelope, ExportJobStatus


@dataclass
class Job:
    status: ExportJobStatus
    done_event: asyncio.Event = field(default_factory=asyncio.Event)


class JobRegistry:
    def __init__(self, max_concurrent: int, ttl_secs: int):
        self._jobs: dict[str, Job] = {}
        self._lock = asyncio.Lock()
        self.semaphore = asyncio.Semaphore(max_concurrent)
        self.ttl_secs = ttl_secs
        # Create the labeled gauge series up front so /metrics reports 0
        # rather than omitting export_active_jobs when idle.
        self._refresh_gauges()

    def _refresh_gauges(self) -> None:
        queued = running = 0
        for job in self._jobs.values():
            if job.status.state == "queued":
                queued += 1
            elif job.status.state == "running":
                running += 1
        EXPORT_ACTIVE_JOBS.labels(state="queued").set(queued)
        EXPORT_ACTIVE_JOBS.labels(state="running").set(running)

    async def get(self, query_hash: str) -> Job | None:
        async with self._lock:
            return self._jobs.get(query_hash)

    async def get_or_create(self, status: ExportJobStatus) -> tuple[Job, bool]:
        async with self._lock:
            existing = self._jobs.get(status.query_hash)
            if existing and existing.status.state in {"queued", "running"}:
                return existing, False
            job = Job(status=status)
            self._jobs[status.query_hash] = job
            self._refresh_gauges()
            return job, True

    async def set_running(self, query_hash: str) -> None:
        async with self._lock:
            job = self._jobs[query_hash]
            job.status.state = "running"
            self._refresh_gauges()

    async def set_progress(self, query_hash: str, emitted: int, total: int) -> None:
        async with self._lock:
            job = self._jobs.get(query_hash)
            if job and job.status.state == "running" and total > 0:
                job.status.item_count = emitted
                job.status.progress_pct = min(99, emitted * 100 // total)

    async def set_ready(self, query_hash: str, item_count: int, file_size_bytes: int) -> None:
        async with self._lock:
            job = self._jobs[query_hash]
            job.status.state = "ready"
            job.status.progress_pct = 100
            job.status.item_count = item_count
            job.status.file_size_bytes = file_size_bytes
            job.status.expires_at = datetime.now(UTC) + timedelta(seconds=self.ttl_secs)
            job.done_event.set()
            self._refresh_gauges()

    async def set_failed(self, query_hash: str, code: str, message: str) -> None:
        async with self._lock:
            job = self._jobs[query_hash]
            job.status.state = "failed"
            job.status.error = ErrorEnvelope(code=code, message=message)
            job.status.expires_at = datetime.now(UTC) + timedelta(seconds=self.ttl_secs)
            job.done_event.set()
            self._refresh_gauges()

    async def active_hashes(self) -> set[str]:
        async with self._lock:
            return {key for key, job in self._jobs.items() if job.status.state in {"queued", "running"}}

    async def queued_or_running_count(self) -> int:
        async with self._lock:
            return sum(1 for job in self._jobs.values() if job.status.state in {"queued", "running"})

    async def cleanup_expired(self) -> None:
        now = datetime.now(UTC)
        async with self._lock:
            expired = [
                key
                for key, job in self._jobs.items()
                if job.status.state in {"ready", "failed"}
                and job.status.expires_at is not None
                and job.status.expires_at <= now
            ]
            for key in expired:
                del self._jobs[key]
            if expired:
                self._refresh_gauges()
