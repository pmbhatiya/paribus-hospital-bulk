from __future__ import annotations

import asyncio
import time
from dataclasses import dataclass
from typing import Dict, Optional

from .schemas import BulkCreateResponse


@dataclass
class BatchRecord:
    batch_id: str
    raw_csv: bytes
    created_at_unix: float
    last_result: Optional[BulkCreateResponse] = None


class BatchStore:
    """
    In-memory store so we can support "resume failed operations" and debugging.
    """

    def __init__(self) -> None:
        self._lock = asyncio.Lock()
        self._batches: Dict[str, BatchRecord] = {}

    async def create(self, batch_id: str, raw_csv: bytes) -> BatchRecord:
        async with self._lock:
            rec = BatchRecord(
                batch_id=batch_id, raw_csv=raw_csv, created_at_unix=time.time()
            )
            self._batches[batch_id] = rec
            return rec

    async def get(self, batch_id: str) -> Optional[BatchRecord]:
        async with self._lock:
            return self._batches.get(batch_id)

    async def set_result(self, batch_id: str, result: BulkCreateResponse) -> None:
        async with self._lock:
            rec = self._batches.get(batch_id)
            if rec is None:
                return
            rec.last_result = result


