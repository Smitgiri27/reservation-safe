"""SQLite connection management, schema initialization, and transactions."""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
import logging
import os
from pathlib import Path
import random
import sqlite3
import time

logger = logging.getLogger(__name__)

DEFAULT_DB_PATH = "data/reservations.db"
DEFAULT_BUSY_TIMEOUT_MS = 30_000
MAX_BEGIN_RETRIES = 15

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS products (
    product_id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    total_stock INTEGER NOT NULL CHECK (total_stock >= 0),
    available_stock INTEGER NOT NULL CHECK (available_stock >= 0 AND available_stock <= total_stock),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    is_deleted INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    deleted_at TEXT,
    retention_until TEXT
);

CREATE TABLE IF NOT EXISTS reservations (
    reservation_id TEXT PRIMARY KEY,
    product_id TEXT NOT NULL REFERENCES products(product_id),
    quantity INTEGER NOT NULL CHECK (quantity > 0),
    status TEXT NOT NULL CHECK (status IN ('active', 'expired', 'cancelled')),
    created_at TEXT NOT NULL,
    updated_at TEXT NOT NULL,
    expires_at TEXT NOT NULL,
    expired_at TEXT,
    cancelled_at TEXT,
    is_deleted INTEGER NOT NULL DEFAULT 0 CHECK (is_deleted IN (0, 1)),
    deleted_at TEXT,
    retention_until TEXT
);

CREATE TABLE IF NOT EXISTS audit_logs (
    audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
    event_type TEXT NOT NULL,
    entity_type TEXT NOT NULL CHECK (entity_type IN ('product', 'reservation')),
    entity_id TEXT NOT NULL,
    product_id TEXT,
    reservation_id TEXT,
    quantity_delta INTEGER,
    available_stock_before INTEGER,
    available_stock_after INTEGER,
    details TEXT NOT NULL DEFAULT '{}',
    created_at TEXT NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_reservations_status_expires
    ON reservations(status, expires_at);

CREATE INDEX IF NOT EXISTS idx_reservations_product_id
    ON reservations(product_id);

CREATE INDEX IF NOT EXISTS idx_audit_logs_entity
    ON audit_logs(entity_type, entity_id);

CREATE INDEX IF NOT EXISTS idx_audit_logs_product
    ON audit_logs(product_id);

CREATE INDEX IF NOT EXISTS idx_audit_logs_created_at
    ON audit_logs(created_at);

-- Database-level guards for 7-year minimum retention and append-only audit log.
CREATE TRIGGER IF NOT EXISTS prevent_products_delete
BEFORE DELETE ON products
BEGIN
    SELECT RAISE(ABORT, 'Hard deletion of products is prohibited by retention policy');
END;

CREATE TRIGGER IF NOT EXISTS prevent_reservations_delete
BEFORE DELETE ON reservations
BEGIN
    SELECT RAISE(ABORT, 'Hard deletion of reservations is prohibited by retention policy');
END;

CREATE TRIGGER IF NOT EXISTS prevent_audit_logs_update
BEFORE UPDATE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only; UPDATE is prohibited');
END;

CREATE TRIGGER IF NOT EXISTS prevent_audit_logs_delete
BEFORE DELETE ON audit_logs
BEGIN
    SELECT RAISE(ABORT, 'audit_logs is append-only; DELETE is prohibited');
END;
"""


def get_default_db_path() -> str:
    """Return configured database path from environment or the default path."""
    return os.environ.get("RESERVATION_DB_PATH", DEFAULT_DB_PATH)


def get_default_busy_timeout_ms() -> int:
    """Return configured SQLite busy timeout in milliseconds."""
    raw = os.environ.get("RESERVATION_BUSY_TIMEOUT_MS", str(DEFAULT_BUSY_TIMEOUT_MS))
    try:
        timeout = int(raw)
        return timeout if timeout > 0 else DEFAULT_BUSY_TIMEOUT_MS
    except ValueError:
        return DEFAULT_BUSY_TIMEOUT_MS


def get_connection(
    db_path: str | Path | None = None,
    busy_timeout_ms: int | None = None,
) -> sqlite3.Connection:
    """Open a configured SQLite connection with explicit transaction control.

    Note:
        ``isolation_level=None`` disables Python's implicit transaction handling
        so ``BEGIN IMMEDIATE``, ``COMMIT``, and ``ROLLBACK`` execute exactly as
        coded.
    """
    resolved_path = str(db_path if db_path is not None else get_default_db_path())
    timeout_ms = busy_timeout_ms if busy_timeout_ms is not None else get_default_busy_timeout_ms()

    is_memory = resolved_path == ":memory:"
    if not is_memory and not resolved_path.startswith("file:"):
        parent = Path(resolved_path).parent
        if str(parent) not in ("", "."):
            parent.mkdir(parents=True, exist_ok=True)

    conn = sqlite3.connect(
        resolved_path,
        timeout=max(timeout_ms / 1000.0, 1.0),
        isolation_level=None,
        check_same_thread=True,
    )
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA foreign_keys = ON;")
    conn.execute(f"PRAGMA busy_timeout = {int(timeout_ms)};")
    if not is_memory:
        # WAL lets readers proceed concurrently with the single SQLite writer.
        conn.execute("PRAGMA journal_mode = WAL;")
        conn.execute("PRAGMA synchronous = NORMAL;")
    return conn


def init_db(
    db_path: str | Path | None = None,
    busy_timeout_ms: int | None = None,
) -> str:
    """Initialize database schema, indexes, and retention triggers idempotently."""
    resolved_path = str(db_path if db_path is not None else get_default_db_path())
    conn = get_connection(resolved_path, busy_timeout_ms=busy_timeout_ms)
    try:
        conn.executescript(SCHEMA_SQL)
        logger.debug("Initialized database schema at %s", resolved_path)
    finally:
        conn.close()
    return resolved_path


def _is_busy_error(exc: sqlite3.OperationalError) -> bool:
    message = str(exc).lower()
    return "locked" in message or "busy" in message


@contextmanager
def write_transaction(
    conn: sqlite3.Connection,
    max_retries: int = MAX_BEGIN_RETRIES,
) -> Iterator[sqlite3.Connection]:
    """Run a block inside a SQLite ``BEGIN IMMEDIATE`` write transaction.

    Acquiring the write lock immediately before reading stock prevents the
    read-modify-write race condition and avoids deferred-lock upgrade deadlocks.
    If any exception occurs inside the block, the transaction is rolled back.
    """
    attempt = 0
    while True:
        try:
            conn.execute("BEGIN IMMEDIATE;")
            break
        except sqlite3.OperationalError as exc:
            if not _is_busy_error(exc) or attempt >= max_retries:
                raise
            attempt += 1
            delay = min(0.01 * (2 ** min(attempt, 6)), 0.25) + random.uniform(0.0, 0.02)
            logger.debug("SQLite busy on BEGIN IMMEDIATE (retry %d/%d), sleeping %.3fs", attempt, max_retries, delay)
            time.sleep(delay)

    try:
        yield conn
        conn.execute("COMMIT;")
    except Exception:
        if conn.in_transaction:
            conn.execute("ROLLBACK;")
        raise
