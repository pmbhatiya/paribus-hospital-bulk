from __future__ import annotations

import asyncio
import time
from typing import Dict, Optional

from .schemas import JobState, JobStatus


class JobStore:
    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._jobs: Dict[str, JobStatus] = {}

    async def create(self, batch_id: str) -> JobStatus:
        async with self._lock:
            job = JobStatus(batch_id=batch_id, state=JobState.queued)
            self._jobs[batch_id] = job
            return job

    async def set_total(self, batch_id: str, *, total: int) -> None:
        async with self._lock:
            job = self._jobs[batch_id]
            job.total_hospitals = total

    async def get(self, batch_id: str) -> Optional[JobStatus]:
        async with self._lock:
            return self._jobs.get(batch_id)

    async def set_running(self, batch_id: str, *, total: int) -> None:
        async with self._lock:
            job = self._jobs[batch_id]
            job.state = JobState.running
            job.total_hospitals = total
            job.started_at_unix = time.time()

    async def bump_progress(self, batch_id: str, *, processed: int, failed: int) -> None:
        async with self._lock:
            job = self._jobs[batch_id]
            job.processed_hospitals = processed
            job.failed_hospitals = failed

    async def set_completed(self, batch_id: str, *, result) -> None:
        async with self._lock:
            job = self._jobs[batch_id]
            job.state = JobState.completed
            job.result = result
            job.finished_at_unix = time.time()

    async def set_failed(self, batch_id: str, *, error: str) -> None:
        async with self._lock:
            job = self._jobs[batch_id]
            job.state = JobState.failed
            job.error = error
            job.finished_at_unix = time.time()


