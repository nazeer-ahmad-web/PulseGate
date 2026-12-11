import time
import uuid
import httpx
import pytest
from fastapi import HTTPException
import redis

from app.config import settings
from app.db import get_connection
from app.idempotency import (
    acquire_idempotency_key,
    complete_idempotency_key,
    compute_request_hash,
)
from app.main import replay_dlq_delivery
from app.rate_limiter import RateLimiter
from app.worker import process_job


def _redis_available() -> bool:
    try:
        r = redis.Redis.from_url(settings.redis_url, decode_responses=True)
        return bool(r.ping())
    except Exception:
        return False


def _db_available() -> bool:
    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("SELECT 1")
        return True
    except Exception:
        return False


pytestmark = pytest.mark.skipif(
    not (_redis_available() and _db_available()),
    reason="Requires running PostgreSQL and Redis (docker compose up -d)",
)


def test_token_bucket_rate_limiter_enforces_limit_and_refills():
    r = redis.Redis.from_url(settings.redis_url, decode_responses=True)
    client_id = f"test-rl-{uuid.uuid4()}"
    key = f"ratelimit:bucket:{client_id}"

    try:
        limiter = RateLimiter(redis_client=r, capacity=3, refill_rate=2.0)

        allowed_results = [limiter.allow_request(client_id) for _ in range(3)]
        assert all(ok is True for ok, _, _ in allowed_results)

        blocked, remaining, retry_after = limiter.allow_request(client_id)
        assert blocked is False
        assert remaining == 0
        assert retry_after >= 1

        time.sleep(1.1)
        refilled, _, _ = limiter.allow_request(client_id)
        assert refilled is True
    finally:
        r.delete(key)


def test_idempotency_replay_conflict_and_mismatch():
    api_key = f"test-api-{uuid.uuid4()}"
    idem_key = f"idem-{uuid.uuid4()}"
    payload_a = {"target_url": "https://example.com/hook", "event_type": "order.paid", "payload": {"id": 1}}
    payload_b = {"target_url": "https://example.com/hook", "event_type": "order.paid", "payload": {"id": 2}}

    hash_a = compute_request_hash(payload_a)
    hash_b = compute_request_hash(payload_b)

    try:
        with get_connection() as conn:
            acquired, code, body = acquire_idempotency_key(conn, api_key, idem_key, hash_a)
            assert acquired is True
            assert code is None
            assert body is None

            # Duplicate while IN_PROGRESS -> 409 Conflict
            with pytest.raises(HTTPException) as exc_in_prog:
                acquire_idempotency_key(conn, api_key, idem_key, hash_a)
            assert exc_in_prog.value.status_code == 409

            complete_idempotency_key(
                conn,
                api_key,
                idem_key,
                202,
                {"delivery_id": "11111111-1111-1111-1111-111111111111", "status": "PENDING"},
            )

        with get_connection() as conn:
            # Same key + same payload -> replay cached response
            acquired2, code2, body2 = acquire_idempotency_key(conn, api_key, idem_key, hash_a)
            assert acquired2 is False
            assert code2 == 202
            assert body2["status"] == "PENDING"

            # Same key + different payload -> 422 Unprocessable Entity
            with pytest.raises(HTTPException) as exc_mismatch:
                acquire_idempotency_key(conn, api_key, idem_key, hash_b)
            assert exc_mismatch.value.status_code == 422
    finally:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "DELETE FROM idempotency_keys WHERE api_key = %s AND idempotency_key = %s",
                    (api_key, idem_key),
                )


def test_worker_retries_to_dead_and_dlq_replay():
    delivery_id = str(uuid.uuid4())

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code=503, json={"error": "upstream unavailable"})

    transport = httpx.MockTransport(handler)

    try:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    """
                    INSERT INTO webhook_deliveries (
                        id, api_key, target_url, event_type, payload,
                        status, attempt_count, max_attempts
                    )
                    VALUES (%s, 'test-key', 'https://mock.local/webhook', 'invoice.sent',
                            '{"invoice_id": 42}'::jsonb, 'PROCESSING', 1, 2)
                    """,
                    (delivery_id,),
                )

        job = {
            "id": delivery_id,
            "target_url": "https://mock.local/webhook",
            "event_type": "invoice.sent",
            "payload": {"invoice_id": 42},
            "attempt_count": 1,
            "max_attempts": 2,
        }

        with httpx.Client(transport=transport) as client:
            process_job(job, client)

        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "SELECT status, attempt_count FROM webhook_deliveries WHERE id = %s",
                    (delivery_id,),
                )
                row = cur.fetchone()
                assert row["status"] == "DEAD"
                assert row["attempt_count"] == 2

        replayed = replay_dlq_delivery(delivery_id)
        assert replayed["status"] == "PENDING"
    finally:
        with get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM webhook_deliveries WHERE id = %s", (delivery_id,))