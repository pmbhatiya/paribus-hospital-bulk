from __future__ import annotations

import time
from contextlib import asynccontextmanager
from typing import Optional
from uuid import uuid4

import asyncio
import httpx
from fastapi import (
    BackgroundTasks,
    FastAPI,
    File,
    HTTPException,
    Query,
    UploadFile,
    WebSocket,
    WebSocketDisconnect,
)
from fastapi.responses import JSONResponse

from .batches import BatchStore
from .config import settings
from .csv_utils import ParsedHospitalRow, parse_and_validate_csv
from .jobs import JobStore
from .schemas import (
    BulkCreateResponse,
    CsvValidationResponse,
    HospitalRowResult,
    JobStatus,
    JobState,
    RowStatus,
)
from .upstream import (
    UpstreamError,
    activate_batch,
    create_hospital,
    get_hospitals_by_batch,
)


job_store = JobStore()
batch_store = BatchStore()


@asynccontextmanager
async def lifespan(app: FastAPI):
    timeout = httpx.Timeout(settings.http_timeout_seconds)
    app.state.http = httpx.AsyncClient(timeout=timeout, follow_redirects=True)
    try:
        yield
    finally:
        await app.state.http.aclose()


app = FastAPI(title="Paribus Hospital Bulk API", version="0.1.0", lifespan=lifespan)


@app.get("/health")
async def health():
    return {"ok": True}


@app.post("/hospitals/bulk/validate", response_model=CsvValidationResponse)
async def validate_csv(file: UploadFile = File(...)):
    raw = await file.read()
    rows, issues = parse_and_validate_csv(raw, max_rows=20)
    return CsvValidationResponse(valid=len(issues) == 0, total_rows=len(rows), issues=issues)


async def _create_one(
    *,
    http: httpx.AsyncClient,
    base_url: str,
    batch_id: str,
    row: ParsedHospitalRow,
) -> HospitalRowResult:
    try:
        created, status_code = await create_hospital(
            http,
            base_url=base_url,
            name=row.name,
            address=row.address,
            phone=row.phone,
            batch_id=batch_id,
        )
        return HospitalRowResult(
            row=row.row_number,
            hospital_id=created.get("id"),
            name=row.name,
            status=RowStatus.created,
            upstream_status_code=status_code,
            upstream_response=created,
        )
    except UpstreamError as e:
        return HospitalRowResult(
            row=row.row_number,
            hospital_id=None,
            name=row.name,
            status=RowStatus.failed,
            error=str(e),
            upstream_status_code=e.status_code,
            upstream_response=e.response,
        )
    except httpx.HTTPError as e:
        return HospitalRowResult(
            row=row.row_number,
            hospital_id=None,
            name=row.name,
            status=RowStatus.failed,
            error=f"HTTP client error: {e}",
        )


async def _process_bulk(
    *,
    http: httpx.AsyncClient,
    batch_id: str,
    raw_csv: bytes,
    job_batch_id: Optional[str] = None,
    only_rows: Optional[set[int]] = None,
) -> BulkCreateResponse:
    rows, issues = parse_and_validate_csv(raw_csv, max_rows=20)
    if issues:
        raise HTTPException(
            status_code=400,
            detail=CsvValidationResponse(
                valid=False, total_rows=len(rows), issues=issues
            ).model_dump(),
        )

    if only_rows is not None:
        rows = [r for r in rows if r.row_number in only_rows]

    total = len(rows)
    if job_batch_id is not None:
        await job_store.set_running(job_batch_id, total=total)

    t0 = time.perf_counter()
    results_by_row: dict[int, HospitalRowResult] = {}

    base_url = settings.hospital_directory_base_url.rstrip("/")

    sem: asyncio.Semaphore | None = None
    if settings.create_concurrency and settings.create_concurrency > 1:
        sem = asyncio.Semaphore(settings.create_concurrency)

    processed = 0
    failed = 0

    async def runner(r: ParsedHospitalRow) -> None:
        nonlocal processed, failed
        if sem is None:
            res = await _create_one(http=http, base_url=base_url, batch_id=batch_id, row=r)
        else:
            async with sem:
                res = await _create_one(http=http, base_url=base_url, batch_id=batch_id, row=r)

        results_by_row[r.row_number] = res
        processed += 1
        if res.status == RowStatus.failed:
            failed += 1
        if job_batch_id is not None:
            await job_store.bump_progress(job_batch_id, processed=processed, failed=failed)

    await asyncio.gather(*(runner(r) for r in rows))

    batch_activated = False
    batch_activation_error: Optional[str] = None
    batch_activation_upstream_status_code: Optional[int] = None
    batch_activation_upstream_response: Optional[object] = None

    results = [results_by_row[k] for k in sorted(results_by_row.keys())]

    if failed == 0:
        try:
            activation_body, activation_status = await activate_batch(
                http, base_url=base_url, batch_id=batch_id
            )
            batch_activated = True
            batch_activation_upstream_status_code = activation_status
            batch_activation_upstream_response = activation_body
            for j in range(len(results)):
                results[j].status = RowStatus.created_and_activated

            # Refresh the per-row upstream snapshots so they reflect the final active=true state
            # (otherwise the upstream create response will still show active=false).
            try:
                batch_hospitals, _ = await get_hospitals_by_batch(
                    http, base_url=base_url, batch_id=batch_id
                )
                by_id = {h.get("id"): h for h in batch_hospitals if isinstance(h, dict)}
                for res in results:
                    if res.hospital_id is not None and res.hospital_id in by_id:
                        res.upstream_response = by_id[res.hospital_id]
            except Exception:
                # Non-fatal: activation already succeeded.
                pass
        except UpstreamError as e:
            batch_activation_error = f"{e} (status={e.status_code})"
            batch_activation_upstream_status_code = e.status_code
            batch_activation_upstream_response = e.response
        except httpx.HTTPError as e:
            batch_activation_error = f"HTTP client error during activation: {e}"

    elapsed = time.perf_counter() - t0
    return BulkCreateResponse(
        batch_id=batch_id,
        total_hospitals=total,
        processed_hospitals=processed,
        failed_hospitals=failed,
        processing_time_seconds=round(elapsed, 6),
        batch_activated=batch_activated,
        batch_activation_error=batch_activation_error,
        batch_activation_upstream_status_code=batch_activation_upstream_status_code,
        batch_activation_upstream_response=batch_activation_upstream_response,
        hospitals=results,
    )


async def _run_job(batch_id: str, raw_csv: bytes, http: httpx.AsyncClient) -> None:
    try:
        result = await _process_bulk(
            http=http, batch_id=batch_id, raw_csv=raw_csv, job_batch_id=batch_id
        )
        await batch_store.set_result(batch_id, result)
        await job_store.set_completed(batch_id, result=result)
    except HTTPException as e:
        await job_store.set_failed(batch_id, error=str(e.detail))
    except Exception as e:
        await job_store.set_failed(batch_id, error=str(e))


async def _run_resume_job(batch_id: str, http: httpx.AsyncClient) -> None:
    try:
        rec = await batch_store.get(batch_id)
        if not rec or not rec.last_result:
            await job_store.set_failed(batch_id, error="Batch not found or not resumable.")
            return

        last = rec.last_result
        failed_rows = {h.row for h in last.hospitals if h.status == RowStatus.failed}
        if not failed_rows and not last.batch_activated:
            # Only activation failed previously; try activation without re-creating.
            base_url = settings.hospital_directory_base_url.rstrip("/")
            activation_body, activation_status = await activate_batch(
                http, base_url=base_url, batch_id=batch_id
            )
            batch_hospitals, _ = await get_hospitals_by_batch(
                http, base_url=base_url, batch_id=batch_id
            )
            by_id = {h.get("id"): h for h in batch_hospitals if isinstance(h, dict)}
            for h in last.hospitals:
                if h.status != RowStatus.failed:
                    h.status = RowStatus.created_and_activated
                if h.hospital_id is not None and h.hospital_id in by_id:
                    h.upstream_response = by_id[h.hospital_id]
            final = last.model_copy(
                update={
                    "batch_activated": True,
                    "batch_activation_error": None,
                    "batch_activation_upstream_status_code": activation_status,
                    "batch_activation_upstream_response": activation_body,
                }
            )
            await batch_store.set_result(batch_id, final)
            await job_store.set_completed(batch_id, result=final)
            return

        await job_store.set_running(batch_id, total=len(failed_rows))
        retry_result = await _process_bulk(
            http=http,
            batch_id=batch_id,
            raw_csv=rec.raw_csv,
            job_batch_id=batch_id,
            only_rows=failed_rows if failed_rows else None,
        )

        # Merge with existing successes
        merged: dict[int, HospitalRowResult] = {h.row: h for h in last.hospitals}
        for h in retry_result.hospitals:
            merged[h.row] = h
        all_rows = [merged[k] for k in sorted(merged.keys())]

        # If activation succeeded, promote all non-failed rows and refresh snapshot for all
        if retry_result.batch_activated:
            base_url = settings.hospital_directory_base_url.rstrip("/")
            try:
                batch_hospitals, _ = await get_hospitals_by_batch(
                    http, base_url=base_url, batch_id=batch_id
                )
                by_id = {h.get("id"): h for h in batch_hospitals if isinstance(h, dict)}
                for r in all_rows:
                    if r.status != RowStatus.failed:
                        r.status = RowStatus.created_and_activated
                    if r.hospital_id is not None and r.hospital_id in by_id:
                        r.upstream_response = by_id[r.hospital_id]
            except Exception:
                pass

        failed_total = sum(1 for h in all_rows if h.status == RowStatus.failed)
        final = BulkCreateResponse(
            batch_id=batch_id,
            total_hospitals=last.total_hospitals,
            processed_hospitals=last.total_hospitals,
            failed_hospitals=failed_total,
            processing_time_seconds=retry_result.processing_time_seconds,
            batch_activated=retry_result.batch_activated,
            batch_activation_error=retry_result.batch_activation_error,
            batch_activation_upstream_status_code=retry_result.batch_activation_upstream_status_code,
            batch_activation_upstream_response=retry_result.batch_activation_upstream_response,
            hospitals=all_rows,
        )
        await batch_store.set_result(batch_id, final)
        await job_store.set_completed(batch_id, result=final)
    except Exception as e:
        await job_store.set_failed(batch_id, error=str(e))


@app.post("/hospitals/bulk", response_model=BulkCreateResponse | JobStatus)
async def bulk_create_hospitals(
    background_tasks: BackgroundTasks,
    async_mode: bool = Query(False, alias="async", description="If true, return 202 and process in background."),
    file: UploadFile = File(...),
):
    raw = await file.read()
    batch_id = str(uuid4())

    http: httpx.AsyncClient = app.state.http

    if async_mode:
        # Validate quickly before scheduling background work
        rows, issues = parse_and_validate_csv(raw, max_rows=20)
        if issues:
            raise HTTPException(
                status_code=400,
                detail=CsvValidationResponse(
                    valid=False, total_rows=len(rows), issues=issues
                ).model_dump(),
            )
        await batch_store.create(batch_id, raw)
        await job_store.create(batch_id)
        await job_store.set_total(batch_id, total=len(rows))
        background_tasks.add_task(_run_job, batch_id, raw, http)
        job = await job_store.get(batch_id)
        return JSONResponse(status_code=202, content=JobStatus.model_validate(job).model_dump())

    await batch_store.create(batch_id, raw)
    result = await _process_bulk(http=http, batch_id=batch_id, raw_csv=raw)
    await batch_store.set_result(batch_id, result)
    return result


@app.get("/jobs/{batch_id}", response_model=JobStatus)
async def get_job(batch_id: str):
    job = await job_store.get(batch_id)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found.")
    return job


@app.post("/hospitals/bulk/{batch_id}/resume", response_model=BulkCreateResponse | JobStatus)
async def resume_bulk(
    batch_id: str,
    background_tasks: BackgroundTasks,
    async_mode: bool = Query(False, alias="async", description="If true, resume in background and return 202."),
):
    rec = await batch_store.get(batch_id)
    if not rec or not rec.last_result:
        raise HTTPException(status_code=404, detail="Batch not found or not resumable.")

    last = rec.last_result
    if last.batch_activated:
        return last

    failed_rows = {h.row for h in last.hospitals if h.status == RowStatus.failed}

    http: httpx.AsyncClient = app.state.http

    if async_mode:
        await job_store.create(batch_id)
        await job_store.set_total(batch_id, total=len(failed_rows))
        background_tasks.add_task(_run_resume_job, batch_id, http)
        job = await job_store.get(batch_id)
        return JSONResponse(status_code=202, content=JobStatus.model_validate(job).model_dump())

    # If only activation failed previously, retry activation without re-creating hospitals.
    if not failed_rows:
        base_url = settings.hospital_directory_base_url.rstrip("/")
        activation_body, activation_status = await activate_batch(
            http, base_url=base_url, batch_id=batch_id
        )
        batch_hospitals, _ = await get_hospitals_by_batch(
            http, base_url=base_url, batch_id=batch_id
        )
        by_id = {h.get("id"): h for h in batch_hospitals if isinstance(h, dict)}
        for h in last.hospitals:
            if h.status != RowStatus.failed:
                h.status = RowStatus.created_and_activated
            if h.hospital_id is not None and h.hospital_id in by_id:
                h.upstream_response = by_id[h.hospital_id]
        final = last.model_copy(
            update={
                "batch_activated": True,
                "batch_activation_error": None,
                "batch_activation_upstream_status_code": activation_status,
                "batch_activation_upstream_response": activation_body,
            }
        )
        await batch_store.set_result(batch_id, final)
        return final

    # Process only failed rows, then merge with prior successes
    retry_result = await _process_bulk(
        http=http,
        batch_id=batch_id,
        raw_csv=rec.raw_csv,
        only_rows=failed_rows,
    )

    # Merge results: keep existing success rows and overlay retried rows
    merged: dict[int, HospitalRowResult] = {h.row: h for h in last.hospitals}
    for h in retry_result.hospitals:
        merged[h.row] = h

    # Recompute totals based on full merged set
    all_rows = [merged[k] for k in sorted(merged.keys())]
    failed_total = sum(1 for h in all_rows if h.status == RowStatus.failed)

    if retry_result.batch_activated:
        # Promote all non-failed rows + refresh snapshot
        base_url = settings.hospital_directory_base_url.rstrip("/")
        try:
            batch_hospitals, _ = await get_hospitals_by_batch(
                http, base_url=base_url, batch_id=batch_id
            )
            by_id = {h.get("id"): h for h in batch_hospitals if isinstance(h, dict)}
            for r in all_rows:
                if r.status != RowStatus.failed:
                    r.status = RowStatus.created_and_activated
                if r.hospital_id is not None and r.hospital_id in by_id:
                    r.upstream_response = by_id[r.hospital_id]
        except Exception:
            pass

    # If retry succeeded for all rows, activation should have happened inside _process_bulk and batch_activated==True.
    final = BulkCreateResponse(
        batch_id=batch_id,
        total_hospitals=last.total_hospitals,
        processed_hospitals=last.total_hospitals,
        failed_hospitals=failed_total,
        processing_time_seconds=retry_result.processing_time_seconds,
        batch_activated=retry_result.batch_activated,
        batch_activation_error=retry_result.batch_activation_error,
        batch_activation_upstream_status_code=retry_result.batch_activation_upstream_status_code,
        batch_activation_upstream_response=retry_result.batch_activation_upstream_response,
        hospitals=all_rows,
    )
    await batch_store.set_result(batch_id, final)
    return final


@app.websocket("/ws/jobs/{batch_id}")
async def ws_job_status(ws: WebSocket, batch_id: str):
    await ws.accept()
    try:
        last_sent = None
        while True:
            job = await job_store.get(batch_id)
            if not job:
                await ws.send_json({"error": "Job not found", "batch_id": batch_id})
                await ws.close(code=1008)
                return

            payload = JobStatus.model_validate(job).model_dump()
            if payload != last_sent:
                await ws.send_json(payload)
                last_sent = payload

            if job.state in (JobState.completed, JobState.failed):
                await ws.close(code=1000)
                return

            await asyncio.sleep(0.5)
    except WebSocketDisconnect:
        return


