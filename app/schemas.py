from __future__ import annotations

from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field


class RowStatus(str, Enum):
    created = "created"
    failed = "failed"
    created_and_activated = "created_and_activated"


class HospitalRowResult(BaseModel):
    row: int = Field(..., description="1-based CSV row number (excluding header).")
    hospital_id: Optional[int] = None
    name: str
    status: RowStatus
    error: Optional[str] = None
    upstream_status_code: Optional[int] = None
    upstream_response: Optional[Any] = None


class BulkCreateResponse(BaseModel):
    batch_id: str
    total_hospitals: int
    processed_hospitals: int
    failed_hospitals: int
    processing_time_seconds: float
    batch_activated: bool
    batch_activation_error: Optional[str] = None
    batch_activation_upstream_status_code: Optional[int] = None
    batch_activation_upstream_response: Optional[Any] = None
    hospitals: list[HospitalRowResult]


class CsvValidationIssue(BaseModel):
    row: Optional[int] = None
    field: Optional[str] = None
    message: str


class CsvValidationResponse(BaseModel):
    valid: bool
    total_rows: int
    issues: list[CsvValidationIssue]


class JobState(str, Enum):
    queued = "queued"
    running = "running"
    completed = "completed"
    failed = "failed"


class JobStatus(BaseModel):
    batch_id: str
    state: JobState
    total_hospitals: int = 0
    processed_hospitals: int = 0
    failed_hospitals: int = 0
    started_at_unix: Optional[float] = None
    finished_at_unix: Optional[float] = None
    result: Optional[BulkCreateResponse] = None
    error: Optional[str] = None


