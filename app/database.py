import os
import aiosqlite

DB_PATH = os.getenv("WEBHOOK_DB_PATH", "webhooks.db")

_db: aiosqlite.Connection | None = None


async def init_db(db_path: str | None = None):
    global _db

    path = db_path or os.getenv("WEBHOOK_DB_PATH", DB_PATH)

    _db = await aiosqlite.connect(
        path,
        timeout=10.0,
        isolation_level=None,
    )

    await _db.executescript("""
        PRAGMA journal_mode=WAL;
        PRAGMA synchronous=NORMAL;
        PRAGMA busy_timeout=10000;

        CREATE TABLE IF NOT EXISTS events (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            idempotency_key TEXT NOT NULL UNIQUE,
            event_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            cleaned_text TEXT NOT NULL DEFAULT '',
            fingerprint TEXT NOT NULL DEFAULT '',
            status TEXT NOT NULL DEFAULT 'pending',
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        );
    """)


def get_db() -> aiosqlite.Connection:
    if _db is None:
        raise RuntimeError("Database has not been initialized")

    return _db


async def reserve_event(
    idempotency_key: str,
    event_id: str,
    tenant_id: str,
) -> bool:

    db = get_db()

    rows = await db.execute_fetchall(
        """
        INSERT INTO events (
            idempotency_key,
            event_id,
            tenant_id,
            status
        )
        VALUES (?, ?, ?, 'pending')
        ON CONFLICT(idempotency_key) DO NOTHING
        RETURNING id
        """,
        (
            idempotency_key,
            event_id,
            tenant_id,
        ),
    )

    return bool(rows)


async def save_processed_event(
    idempotency_key: str,
    cleaned_text: str,
    fingerprint: str,
):
    db = get_db()

    await db.execute_fetchall(
        """
        UPDATE events
        SET cleaned_text = ?,
            fingerprint = ?,
            status = 'processing'
        WHERE idempotency_key = ?
        """,
        (
            cleaned_text,
            fingerprint,
            idempotency_key,
        ),
    )


async def update_status(
    idempotency_key: str,
    status: str,
):
    db = get_db()

    await db.execute_fetchall(
        """
        UPDATE events
        SET status = ?
        WHERE idempotency_key = ?
        """,
        (
            status,
            idempotency_key,
        ),
    )


async def mark_delivered(idempotency_key: str):
    await update_status(idempotency_key, "delivered")


async def mark_failed(idempotency_key: str):
    await update_status(idempotency_key, "failed")


async def close_db():
    global _db

    if _db is not None:
        await _db.close()
        _db = None
