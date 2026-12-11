from datetime import datetime, timedelta, timezone
import hashlib
import json
from typing import Any
from fastapi import HTTPException
import psycopg
from psycopg.types.json import Jsonb


def compute_request_hash(payload: dict[str, Any]) -> str:
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(canonical).hexdigest()


def acquire_idempotency_key(
    conn: psycopg.Connection,
    api_key: str,
    idempotency_key: str,
    request_hash: str,
    ttl_hours: int = 24,
) -> tuple[bool, int | None, dict[str, Any] | None]:
    """
    Returns (acquired, cached_status_code, cached_response_body).
    If acquired is True, caller should execute the operation and call complete_idempotency_key().
    If acquired is False, caller should return (cached_status_code, cached_response_body).
    """
    expires_at = datetime.now(timezone.utc) + timedelta(hours=ttl_hours)

    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO idempotency_keys (api_key, idempotency_key, request_hash, status, expires_at)
            VALUES (%s, %s, %s, 'IN_PROGRESS', %s)
            ON CONFLICT (api_key, idempotency_key) DO NOTHING
            RETURNING id
            """,
            (api_key, idempotency_key, request_hash, expires_at),
        )
        inserted = cur.fetchone()
        if inserted:
            return True, None, None

        cur.execute(
            """
            SELECT request_hash, status, response_code, response_body
            FROM idempotency_keys
            WHERE api_key = %s AND idempotency_key = %s
            """,
            (api_key, idempotency_key),
        )
        row = cur.fetchone()

    if not row:
        raise HTTPException(status_code=500, detail="Idempotency record lookup failed")

    if row["request_hash"] != request_hash:
        raise HTTPException(
            status_code=422,
            detail="Idempotency-Key reused with a different request payload",
        )

    if row["status"] == "COMPLETED":
        return False, row["response_code"], row["response_body"]

    raise HTTPException(
        status_code=409,
        detail="Request with this Idempotency-Key is currently in progress",
    )


def complete_idempotency_key(
    conn: psycopg.Connection,
    api_key: str,
    idempotency_key: str,
    response_code: int,
    response_body: dict[str, Any],
) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            UPDATE idempotency_keys
            SET status = 'COMPLETED',
                response_code = %s,
                response_body = %s
            WHERE api_key = %s AND idempotency_key = %s
            """,
            (response_code, Jsonb(response_body), api_key, idempotency_key),
        )