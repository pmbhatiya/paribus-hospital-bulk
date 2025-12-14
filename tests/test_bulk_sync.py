import re

import httpx
import respx
from fastapi.testclient import TestClient

from app.main import app


@respx.mock
def test_bulk_create_success_activates_batch():
    # Mock upstream POST /hospitals/ twice
    create_route = respx.post("https://hospital-directory.onrender.com/hospitals/")
    create_route.mock(
        side_effect=[
            httpx.Response(201, json={"id": 101, "name": "General Hospital"}),
            httpx.Response(201, json={"id": 102, "name": "Clinic Two"}),
        ]
    )

    # Mock upstream PATCH /hospitals/batch/{batch_id}/activate for any UUID
    respx.patch(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+/activate$"
        )
    ).mock(return_value=httpx.Response(200, json={"activated": True}))

    # Mock upstream GET /hospitals/batch/{batch_id} (refresh snapshot after activation)
    respx.get(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+$"
        )
    ).mock(
        return_value=httpx.Response(
            200,
            json=[
                {"id": 101, "name": "General Hospital", "active": True},
                {"id": 102, "name": "Clinic Two", "active": True},
            ],
        )
    )

    csv_content = "name,address,phone\nGeneral Hospital,123 Main St,555-1234\nClinic Two,50 Broadway,\n"
    files = {"file": ("hospitals.csv", csv_content, "text/csv")}

    with TestClient(app) as client:
        resp = client.post("/hospitals/bulk", files=files)
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["total_hospitals"] == 2
    assert data["failed_hospitals"] == 0
    assert data["batch_activated"] is True
    assert data["hospitals"][0]["status"] == "created_and_activated"


@respx.mock
def test_bulk_create_partial_failure_does_not_activate_batch():
    respx.post("https://hospital-directory.onrender.com/hospitals/").mock(
        side_effect=[
            httpx.Response(201, json={"id": 201, "name": "Ok Hospital"}),
            httpx.Response(422, json={"detail": "bad row"}),
        ]
    )

    activate_route = respx.patch(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+/activate$"
        )
    ).mock(return_value=httpx.Response(200, json={"activated": True}))

    csv_content = "name,address\nOk Hospital,1 Road\nBad Hospital,2 Road\n"
    files = {"file": ("hospitals.csv", csv_content, "text/csv")}

    with TestClient(app) as client:
        resp = client.post("/hospitals/bulk", files=files)
    assert resp.status_code == 200, resp.text
    data = resp.json()
    assert data["failed_hospitals"] == 1
    assert data["batch_activated"] is False
    assert activate_route.called is False


