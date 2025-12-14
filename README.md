# Paribus Hospital Bulk Processing API

This service implements the **Bulk Processing System** It accepts a CSV upload, creates hospitals via the upstream Hospital Directory API and (only if all rows succeed) activates the batch.

Upstream API docs: `https://hospital-directory.onrender.com/docs`

## Requirements implemented

- `POST /hospitals/bulk`: upload CSV (`name,address,phone` where `phone` is optional), **max 20 rows**
- Generates a **UUID batch id**
- Calls upstream `POST /hospitals/` for each row with `creation_batch_id`
- If all rows succeed, calls upstream `PATCH /hospitals/batch/{batch_id}/activate`
- Returns comprehensive results in the response

## Bonus features

- `POST /hospitals/bulk/validate`: validate CSV format/rows without calling upstream
- Optional async processing: `POST /hospitals/bulk?async=true` returns `202` immediately and you can poll `GET /jobs/{batch_id}`
- Resume capability: `POST /hospitals/bulk/{batch_id}/resume` retries only failed rows for an existing batch
- WebSocket progress: `GET ws://.../ws/jobs/{batch_id}` streams job status updates until completed/failed

---

## Run locally (without Docker)

```bash
cd paribus-hospital-bulk
python -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
```

Open Swagger UI at `http://127.0.0.1:8000/docs`.

### Environment variables

- `HOSPITAL_DIRECTORY_BASE_URL` (default: `https://hospital-directory.onrender.com`)
- `HTTP_TIMEOUT_SECONDS` (default: `15`)
- `CREATE_CONCURRENCY` (default: `5`) - max concurrent upstream creates (max CSV is 20)

Copy example:

```bash
cp env.example .env
```

---

## Run with Docker

```bash
cd paribus-hospital-bulk
docker compose up --build
```

---

## CSV format

CSV must have a header row with:

- `name` (required)
- `address` (required)
- `phone` (optional)

Example:

```csv
name,address,phone
General Hospital,123 Main St,555-1234
Clinic Two,50 Broadway,
```

---

## Example request

```bash
curl -X POST "http://127.0.0.1:8000/hospitals/bulk" \
  -F "file=@hospitals.csv"
```

Async:

```bash
curl -X POST "http://127.0.0.1:8000/hospitals/bulk?async=true" \
  -F "file=@hospitals.csv"
```

Then poll:

```bash
curl "http://127.0.0.1:8000/jobs/<batch_id>"
```

WebSocket (example with `wscat`):

```bash
wscat -c "ws://127.0.0.1:8000/ws/jobs/<batch_id>"
```

Resume a failed batch:

```bash
curl -X POST "http://127.0.0.1:8000/hospitals/bulk/<batch_id>/resume"
```

Resume async (returns `202`):

```bash
curl -X POST "http://127.0.0.1:8000/hospitals/bulk/<batch_id>/resume?async=true"
```

---

## Deployment (Render)

Use a Python web service with start command:

```bash
uvicorn app.main:app --host 0.0.0.0 --port $PORT
```


