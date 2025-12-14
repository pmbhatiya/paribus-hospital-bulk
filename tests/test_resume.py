import re

import httpx
import respx
from fastapi.testclient import TestClient

from app.main import app


@respx.mock
def test_resume_retries_only_failed_rows_and_activates():
    """
    First bulk run: 2 rows, second row fails -> no activation.
    Resume: retries only the failed row, then activates batch.
    """
    # Two creates: first success, second fails
    create_route = respx.post("https://hospital-directory.onrender.com/hospitals/")
    create_route.mock(
        side_effect=[
            httpx.Response(201, json={"id": 1001, "name": "A", "active": False}),
            httpx.Response(422, json={"detail": "bad row"}),
            # Resume should retry only once (the failed row)
            httpx.Response(201, json={"id": 1002, "name": "B", "active": False}),
        ]
    )

    activate_route = respx.patch(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+/activate$"
        )
    ).mock(return_value=httpx.Response(200, json={"activated_count": 2}))

    # After activation, we refresh via GET batch
    respx.get(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+$"
        )
    ).mock(
        return_value=httpx.Response(
            200, json=[{"id": 1001, "active": True}, {"id": 1002, "active": True}]
        )
    )

    csv_content = "name,address\nA,Addr1\nB,Addr2\n"
    files = {"file": ("hospitals.csv", csv_content, "text/csv")}

    with TestClient(app) as client:
        r1 = client.post("/hospitals/bulk", files=files)
        assert r1.status_code == 200
        d1 = r1.json()
        assert d1["failed_hospitals"] == 1
        assert d1["batch_activated"] is False

        batch_id = d1["batch_id"]
        r2 = client.post(f"/hospitals/bulk/{batch_id}/resume")
        assert r2.status_code == 200, r2.text
        d2 = r2.json()

    assert d2["batch_activated"] is True
    assert d2["failed_hospitals"] == 0
    assert [h["status"] for h in d2["hospitals"]] == [
        "created_and_activated",
        "created_and_activated",
    ]

    # Ensure we called create exactly 3 times (2 initial + 1 retry)
    assert create_route.call_count == 3
    assert activate_route.called is True


