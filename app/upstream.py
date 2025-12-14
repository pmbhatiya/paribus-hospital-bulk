from __future__ import annotations

from typing import Any, Optional

import httpx


class UpstreamError(Exception):
    def __init__(
        self, message: str, *, status_code: Optional[int] = None, response: Any = None
    ):
        super().__init__(message)
        self.status_code = status_code
        self.response = response


async def create_hospital(
    client: httpx.AsyncClient,
    *,
    base_url: str,
    name: str,
    address: str,
    phone: Optional[str],
    batch_id: str,
) -> tuple[dict[str, Any], int]:
    payload: dict[str, Any] = {
        "name": name,
        "address": address,
        "creation_batch_id": batch_id,
    }
    if phone is not None:
        payload["phone"] = phone

    resp = await client.post(f"{base_url}/hospitals/", json=payload)
    if not resp.is_success:
        try:
            body = resp.json()
        except Exception:
            body = resp.text
        raise UpstreamError(
            "Upstream create hospital failed.",
            status_code=resp.status_code,
            response=body,
        )

    try:
        return resp.json(), resp.status_code
    except Exception:
        raise UpstreamError(
            "Upstream create hospital returned non-JSON response.",
            status_code=resp.status_code,
            response=resp.text,
        )


async def activate_batch(
    client: httpx.AsyncClient, *, base_url: str, batch_id: str
) -> tuple[dict[str, Any], int]:
    resp = await client.patch(f"{base_url}/hospitals/batch/{batch_id}/activate")
    if not resp.is_success:
        try:
            body = resp.json()
        except Exception:
            body = resp.text
        raise UpstreamError(
            "Upstream batch activate failed.",
            status_code=resp.status_code,
            response=body,
        )

    try:
        return resp.json(), resp.status_code
    except Exception:
        raise UpstreamError(
            "Upstream batch activate returned non-JSON response.",
            status_code=resp.status_code,
            response=resp.text,
        )


async def get_hospitals_by_batch(
    client: httpx.AsyncClient, *, base_url: str, batch_id: str
) -> tuple[list[dict[str, Any]], int]:
    resp = await client.get(f"{base_url}/hospitals/batch/{batch_id}")
    if not resp.is_success:
        try:
            body = resp.json()
        except Exception:
            body = resp.text
        raise UpstreamError(
            "Upstream get hospitals by batch failed.",
            status_code=resp.status_code,
            response=body,
        )

    try:
        data = resp.json()
        if not isinstance(data, list):
            raise ValueError("Expected list response")
        return data, resp.status_code
    except Exception:
        raise UpstreamError(
            "Upstream get hospitals by batch returned unexpected response.",
            status_code=resp.status_code,
            response=resp.text,
        )


