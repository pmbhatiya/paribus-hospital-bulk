import re
import time

import httpx
import respx
from fastapi.testclient import TestClient

from app.main import app


@respx.mock
def test_websocket_streams_job_updates_until_completed():
    # Mock upstream POST /hospitals/ for 2 rows
    respx.post("https://hospital-directory.onrender.com/hospitals/").mock(
        side_effect=[
            httpx.Response(201, json={"id": 2001, "name": "A", "active": False}),
            httpx.Response(201, json={"id": 2002, "name": "B", "active": False}),
        ]
    )
    respx.patch(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+/activate$"
        )
    ).mock(return_value=httpx.Response(200, json={"activated_count": 2}))
    respx.get(
        url__regex=re.compile(
            r"^https://hospital-directory\.onrender\.com/hospitals/batch/.+$"
        )
    ).mock(
        return_value=httpx.Response(
            200, json=[{"id": 2001, "active": True}, {"id": 2002, "active": True}]
        )
    )

    csv_content = "name,address\nA,Addr1\nB,Addr2\n"

    with TestClient(app) as client:
        start = client.post(
            "/hospitals/bulk?async=true",
            files={"file": ("hospitals.csv", csv_content, "text/csv")},
        )
        assert start.status_code == 202
        batch_id = start.json()["batch_id"]

        states = []
        with client.websocket_connect(f"/ws/jobs/{batch_id}") as ws:
            # We may receive 1+ messages; read until the server closes or we hit a cap.
            for _ in range(30):
                try:
                    msg = ws.receive_json()
                    if "state" in msg:
                        states.append(msg["state"])
                    if msg.get("state") == "completed":
                        break
                except Exception:
                    break
                time.sleep(0.05)

    assert "completed" in states


