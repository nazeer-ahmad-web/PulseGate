# PulseGate — Rate-Limited & Idempotent Webhook Dispatcher

A backend service built with **FastAPI**, **PostgreSQL**, **Redis**, and **Docker** that enforces per-client rate limits, prevents duplicate side effects via idempotency keys, and delivers outbound webhooks asynchronously with exponential backoff, jitter, and dead-letter queue (DLQ) replay.

## Architecture & Flow

1. **Rate Limiting (`Redis` + `Lua`):** Atomic token-bucket check per `X-API-Key` (or client IP) with `X-RateLimit-Remaining` and `429 Too Many Requests` + `Retry-After` on burst limits.
2. **Idempotency (`PostgreSQL`):** Canonical SHA-256 request hashing with `Idempotency-Key` tracking (`IN_PROGRESS` -> `409 Conflict`, payload mismatch -> `422`, completed duplicate -> cached response replay + `X-Idempotent-Replay: true`).
3. **Durable Queue & Worker (`PostgreSQL` + `httpx`):** Pending deliveries are claimed with `FOR UPDATE SKIP LOCKED`, signed with HMAC-SHA256 (`X-PulseGate-Signature`), retried with exponential backoff + jitter on transient errors, moved to `DEAD` after `max_attempts`, and replayed via `/v1/dlq/{delivery_id}/replay`.

## Quick Start

1. Start PostgreSQL and Redis:
   - `docker compose up -d`
2. Create your environment file and virtual environment:
   - `copy .env.example .env`
   - `py -3.10 -m venv .venv`
   - `.\.venv\Scripts\Activate.ps1`
   - `python -m pip install -r requirements.txt`
3. Run the API and worker in separate terminals (with `.venv` active):
   - Terminal 1 (API): `python -m uvicorn app.main:app --reload --port 8000`
   - Terminal 2 (Worker): `python -m app.worker`

## Endpoints

- `GET /health` — Verifies Redis and PostgreSQL connectivity.
- `POST /v1/webhooks/dispatch` — Rate-limits, deduplicates by `Idempotency-Key`, and enqueues a webhook delivery (`202 Accepted`).
- `GET /v1/deliveries/{delivery_id}` — Returns delivery status and full `delivery_attempts` audit history.
- `POST /v1/dlq/{delivery_id}/replay` — Resets a `DEAD` delivery back to `PENDING` for reprocessing.

## Running Tests

- `python -m pytest -v`