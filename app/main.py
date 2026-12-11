from datetime import datetime, timezone
from typing import Any
import uuid
from fastapi import FastAPI, Header, HTTPException, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field, HttpUrl
from psycopg.types.json import Jsonb
import redis

from app.config import settings
from app.db import get_connection
from app.idempotency import (
    acquire_idempotency_key,
    complete_idempotency_key,
    compute_request_hash,
)
from app.rate_limiter import RateLimiter

app = FastAPI(title="PulseGate — Rate-Limited & Idempotent Webhook Dispatcher", version="0.1.0")

redis_client = redis.Redis.from_url(settings.redis_url, decode_responses=True)
rate_limiter = RateLimiter(
    redis_client=redis_client,
    capacity=settings.rate_limit_capacity,
    refill_rate=settings.rate_limit_refill_rate,
)


class DispatchRequest(BaseModel):
    target_url: HttpUrl
    event_type: str = Field(..., min_length=1, max_length=100)
    payload: dict[str, Any]
    max_attempts: int = Field(default=5, ge=1, le=10)


@app.get("/health")
def health() -> dict[str, str]:
    redis_client.ping()
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT 1")
    return {"status": "ok"}


@app.post("/v1/webhooks/dispatch", status_code=202)
def dispatch_webhook(
    body: DispatchRequest,
    request: Request,
    x_api_key: str | None = Header(default=None, alias="X-API-Key"),
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    client_key = x_api_key or (request.client.host if request.client else "anonymous")

    allowed, remaining, retry_after = rate_limiter.allow_request(client_key, cost=1)
    headers = {
        "X-RateLimit-Remaining": str(remaining),
    }
    if not allowed:
        headers["Retry-After"] = str(retry_after)
        return JSONResponse(
            status_code=429,
            content={"detail": "Rate limit exceeded", "retry_after_seconds": retry_after},
            headers=headers,
        )

    if not idempotency_key:
        raise HTTPException(status_code=400, detail="Idempotency-Key header is required")

    payload_dict = {
        "target_url": str(body.target_url),
        "event_type": body.event_type,
        "payload": body.payload,
        "max_attempts": body.max_attempts,
    }
    req_hash = compute_request_hash(payload_dict)

    with get_connection() as conn:
        acquired, cached_code, cached_body = acquire_idempotency_key(
            conn=conn,
            api_key=client_key,
            idempotency_key=idempotency_key,
            request_hash=req_hash,
        )
        if not acquired:
            headers["X-Idempotent-Replay"] = "true"
            return JSONResponse(
                status_code=cached_code or 202,
                content=cached_body,
                headers=headers,
            )

        delivery_id = str(uuid.uuid4())
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO webhook_deliveries (
                    id, api_key, target_url, event_type, payload, status, max_attempts
                )
                VALUES (%s, %s, %s, %s, %s, 'PENDING', %s)
                """,
                (
                    delivery_id,
                    client_key,
                    str(body.target_url),
                    body.event_type,
                    Jsonb(body.payload),
                    body.max_attempts,
                ),
            )

        response_body = {
            "delivery_id": delivery_id,
            "status": "PENDING",
            "event_type": body.event_type,
        }
        complete_idempotency_key(
            conn=conn,
            api_key=client_key,
            idempotency_key=idempotency_key,
            response_code=202,
            response_body=response_body,
        )

    return JSONResponse(status_code=202, content=response_body, headers=headers)


@app.get("/v1/deliveries/{delivery_id}")
def get_delivery(delivery_id: str):
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT id, api_key, target_url, event_type, payload, status,
                       attempt_count, max_attempts, next_retry_at, last_error,
                       created_at, updated_at
                FROM webhook_deliveries
                WHERE id = %s
                """,
                (delivery_id,),
            )
            delivery = cur.fetchone()
            if not delivery:
                raise HTTPException(status_code=404, detail="Delivery not found")

            cur.execute(
                """
                SELECT attempt_number, http_status, latency_ms, error_message, attempted_at
                FROM delivery_attempts
                WHERE delivery_id = %s
                ORDER BY attempt_number ASC
                """,
                (delivery_id,),
            )
            attempts = cur.fetchall()

    return {"delivery": delivery, "attempts": attempts}


@app.post("/v1/dlq/{delivery_id}/replay")
def replay_dlq_delivery(delivery_id: str):
    now = datetime.now(timezone.utc)
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                UPDATE webhook_deliveries
                SET status = 'PENDING',
                    attempt_count = 0,
                    next_retry_at = %s,
                    last_error = NULL,
                    updated_at = %s
                WHERE id = %s AND status = 'DEAD'
                RETURNING id, status
                """,
                (now, now, delivery_id),
            )
            updated = cur.fetchone()

    if not updated:
        raise HTTPException(
            status_code=400,
            detail="Delivery not found or not currently in DEAD state",
        )

    return {"delivery_id": str(updated["id"]), "status": updated["status"]}