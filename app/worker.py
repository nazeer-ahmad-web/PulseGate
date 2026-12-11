from datetime import datetime, timedelta, timezone
import hashlib
import hmac
import json
import random
import time
import httpx

from app.config import settings
from app.db import get_connection


def sign_payload(secret: str, raw_body: bytes) -> str:
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def compute_backoff_seconds(attempt_number: int) -> float:
    base = min(300.0, 2.0 ** attempt_number)
    jitter = random.uniform(0.0, 0.5 * base)
    return base + jitter


def claim_due_jobs(batch_size: int = 10) -> list[dict]:
    now = datetime.now(timezone.utc)
    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                WITH due AS (
                    SELECT id
                    FROM webhook_deliveries
                    WHERE status = 'PENDING' AND next_retry_at <= %s
                    ORDER BY next_retry_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                )
                UPDATE webhook_deliveries w
                SET status = 'PROCESSING', updated_at = %s
                FROM due
                WHERE w.id = due.id
                RETURNING w.id, w.target_url, w.event_type, w.payload,
                          w.attempt_count, w.max_attempts
                """,
                (now, batch_size, now),
            )
            return cur.fetchall()


def process_job(job: dict, client: httpx.Client) -> None:
    delivery_id = str(job["id"])
    attempt_number = job["attempt_count"] + 1
    max_attempts = job["max_attempts"]

    envelope = {
        "delivery_id": delivery_id,
        "event_type": job["event_type"],
        "attempt": attempt_number,
        "payload": job["payload"],
    }
    raw_body = json.dumps(envelope, separators=(",", ":")).encode("utf-8")
    signature = sign_payload(settings.webhook_signing_secret, raw_body)

    start = time.perf_counter()
    http_status: int | None = None
    error_message: str | None = None
    success = False

    try:
        resp = client.post(
            job["target_url"],
            content=raw_body,
            headers={
                "Content-Type": "application/json",
                "X-PulseGate-Delivery-Id": delivery_id,
                "X-PulseGate-Signature": signature,
            },
            timeout=5.0,
        )
        http_status = resp.status_code
        if 200 <= resp.status_code < 300:
            success = True
        else:
            error_message = f"Non-2xx status: {resp.status_code}"
    except Exception as exc:
        error_message = str(exc)

    latency_ms = int((time.perf_counter() - start) * 1000)
    now = datetime.now(timezone.utc)

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                INSERT INTO delivery_attempts (
                    delivery_id, attempt_number, http_status, latency_ms, error_message
                )
                VALUES (%s, %s, %s, %s, %s)
                """,
                (delivery_id, attempt_number, http_status, latency_ms, error_message),
            )

            if success:
                cur.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'DELIVERED',
                        attempt_count = %s,
                        last_error = NULL,
                        updated_at = %s
                    WHERE id = %s
                    """,
                    (attempt_number, now, delivery_id),
                )
            elif attempt_number < max_attempts:
                delay = compute_backoff_seconds(attempt_number)
                next_retry = now + timedelta(seconds=delay)
                cur.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'PENDING',
                        attempt_count = %s,
                        next_retry_at = %s,
                        last_error = %s,
                        updated_at = %s
                    WHERE id = %s
                    """,
                    (attempt_number, next_retry, error_message, now, delivery_id),
                )
            else:
                cur.execute(
                    """
                    UPDATE webhook_deliveries
                    SET status = 'DEAD',
                        attempt_count = %s,
                        last_error = %s,
                        updated_at = %s
                    WHERE id = %s
                    """,
                    (attempt_number, error_message, now, delivery_id),
                )


def run_worker() -> None:
    print("PulseGate worker started...")
    with httpx.Client() as client:
        while True:
            jobs = claim_due_jobs(batch_size=10)
            if not jobs:
                time.sleep(settings.worker_poll_interval_sec)
                continue
            for job in jobs:
                process_job(job, client)


if __name__ == "__main__":
    run_worker()